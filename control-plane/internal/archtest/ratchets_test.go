package archtest_test

import (
	"fmt"
	"go/ast"
	"go/importer"
	"go/parser"
	"go/token"
	"go/types"
	"path/filepath"
	"sort"
	"strings"
	"testing"

	"golang.org/x/tools/go/packages"
)

// apiHTTPDirectStoreRatchet freezes the exact set of non-test files in
// control-plane/internal/api/http that either call Store.WithTx / Store.Read /
// Store.System directly OR import store/tenant or store/system, together with
// each file's exact direct store call count.
//
// Phase 3 burns every entry down to 0 and removes it from this map. Adding a
// new file, increasing any call count, OR cleaning up a file/call-site without
// tightening this map fails closed immediately.
var apiHTTPDirectStoreRatchet = map[string]int{
	"ao_routes.go":                      8,
	"auth.go":                           3,
	"backlog.go":                        1,
	"boundary_proposals.go":             1,
	"config.go":                         0, // imports store/system for SystemStore interface
	"escalations.go":                    1,
	"forge_sync.go":                     12,
	"forge_sync_handlers.go":            1,
	"interactive_sessions.go":           1,
	"interactive_sessions_broker.go":    5,
	"interactive_sessions_events.go":    5,
	"interactive_sessions_grants.go":    4,
	"interactive_sessions_lifecycle.go": 12,
	"interactive_sessions_reaper.go":    3,
	"planning_routes.go":                7,
	"projects_graph.go":                 2,
	"provider_auth_routes.go":           4,
	"remote_tasks.go":                   5,
	"remote_tasks_routing.go":           1,
	"stories.go":                        4,
}

// apiHTTPDirectStoreCallCeiling is the monotonic total call-site ceiling across
// all files in control-plane/internal/api/http.
const apiHTTPDirectStoreCallCeiling = 80

// multiTenantToggleRatchetFiles freezes the exact sorted list of non-test files
// (relative to control-plane/) declaring or referencing any legacy single-vs-
// multi-tenant toggle symbol (MultiTenant, multiTenant, RequireTenant,
// DefaultTenantID, defaultTenantID).
//
// Phase 2 burns this list down to empty. Adding any new file OR cleaning up an
// existing file without removing it here fails closed immediately.
var multiTenantToggleRatchetFiles = []string{
	"cmd/ao-control/acp_role.go",
	"cmd/ao-control/config.go",
	"cmd/ao-control/control.go",
	"cmd/ao-control/egress_role.go",
	"cmd/ao-control/main.go",
	"internal/acpgateway/auth_custody.go",
	"internal/acpgateway/gateway.go",
	"internal/acpgateway/introspect.go",
	"internal/acpgateway/openbao.go",
	"internal/acpgateway/session.go",
	"internal/api/domain/tenant.go",
	"internal/api/http/auth.go",
	"internal/api/http/backlog.go",
	"internal/api/http/boundary_proposals.go",
	"internal/api/http/config.go",
	"internal/api/http/escalations.go",
	"internal/api/http/forge_sync.go",
	"internal/api/http/interactive_sessions.go",
	"internal/api/http/interactive_sessions_broker.go",
	"internal/api/http/interactive_sessions_events.go",
	"internal/api/http/interactive_sessions_grants.go",
	"internal/api/http/interactive_sessions_lifecycle.go",
	"internal/api/http/interactive_sessions_reaper.go",
	"internal/api/http/otlp_relay.go",
	"internal/api/http/planning_routes.go",
	"internal/api/http/projects_graph.go",
	"internal/api/http/projects_handlers.go",
	"internal/api/http/projects_validation.go",
	"internal/api/http/provider_auth_routes.go",
	"internal/api/http/remote_tasks.go",
	"internal/api/http/remote_tasks_routing.go",
	"internal/api/http/session_routes.go",
	"internal/bundles/handler.go",
	"internal/bundles/local.go",
	"internal/bundles/s3.go",
	"internal/bundles/types.go",
	"internal/dispatcher/dispatcher.go",
	"internal/dispatcher/types.go",
	"internal/egress/egress.go",
	"internal/egress/forge.go",
	"internal/egress/llm.go",
	"internal/romcp/cluster.go",
	"internal/romcp/config.go",
	"internal/romcp/factory.go",
	"internal/romcp/mcp.go",
	"internal/romcp/openobserve.go",
	"internal/tokens/service.go",
	"internal/workstream/intake.go",
	"internal/workstream/mcp.go",
	"internal/workstream/spawn.go",
}

var legacyMultiTenantSymbols = map[string]bool{
	"MultiTenant":     true,
	"multiTenant":     true,
	"RequireTenant":   true,
	"DefaultTenantID": true,
	"defaultTenantID": true,
}

// TestArch_APIHTTPDirectStoreRatchet enforces a strict monotonic contraction
// ratchet on direct store persistence calls and store/{tenant,system} imports
// inside control-plane/internal/api/http (PRODUCT.md Invariant #3).
func TestArch_APIHTTPDirectStoreRatchet(t *testing.T) {
	pkgs := loadControlPlanePackages(t)

	httpPkgIndex := -1
	for i, p := range pkgs {
		if p.PkgPath == apiHTTPPkgPath {
			httpPkgIndex = i
			break
		}
	}
	if httpPkgIndex < 0 {
		t.Fatalf("package %s not found", apiHTTPPkgPath)
	}
	httpPkg := pkgs[httpPkgIndex]

	actual := make(map[string]int)
	totalCalls := 0
	for i, file := range httpPkg.Syntax {
		base := ""
		if i < len(httpPkg.CompiledGoFiles) {
			base = filepath.Base(httpPkg.CompiledGoFiles[i])
		}
		importsRepoPkg := false
		for _, imp := range file.Imports {
			path := strings.Trim(imp.Path.Value, `"`)
			if path == tenantStorePath || path == systemStorePath {
				importsRepoPkg = true
				break
			}
		}
		calls := 0
		ast.Inspect(file, func(n ast.Node) bool {
			call, ok := n.(*ast.CallExpr)
			if !ok {
				return true
			}
			if isDirectStoreTxCall(httpPkg.TypesInfo, call) {
				calls++
			}
			return true
		})
		if calls > 0 || importsRepoPkg {
			actual[base] = calls
			totalCalls += calls
		}
	}

	violations := evaluateDirectStoreRatchet(actual, apiHTTPDirectStoreRatchet, totalCalls, apiHTTPDirectStoreCallCeiling)
	if len(violations) > 0 {
		t.Fatalf("api/http direct store ratchet failed (total=%d, ceiling=%d):\n- %s",
			totalCalls, apiHTTPDirectStoreCallCeiling, strings.Join(violations, "\n- "))
	}

	t.Run("RatchetFailsClosed", func(t *testing.T) {
		errs := evaluateDirectStoreRatchet(
			map[string]int{
				"unchanged.go": 2,
				"regressed.go": 3,
				"improved.go":  1,
				"brand_new.go": 1,
			},
			map[string]int{
				"unchanged.go": 2,
				"regressed.go": 2,
				"improved.go":  2,
				"cleaned.go":   1,
			},
			7,
			7,
		)
		if len(errs) != 4 {
			t.Fatalf("expected 4 ratchet violations (new file, increased count, tighten decreased count, stale cleaned file), got %d: %v", len(errs), errs)
		}
		ceilErrs := evaluateDirectStoreRatchet(
			map[string]int{"a.go": 2},
			map[string]int{"a.go": 2},
			2,
			1,
		)
		if len(ceilErrs) != 1 {
			t.Fatalf("expected 1 ceiling violation, got %d: %v", len(ceilErrs), ceilErrs)
		}
	})
}

func evaluateDirectStoreRatchet(actual, expected map[string]int, totalCalls, ceiling int) []string {
	var violations []string
	for _, file := range sortedKeys(actual) {
		got := actual[file]
		want, ok := expected[file]
		switch {
		case !ok:
			violations = append(violations, fmt.Sprintf("new api/http file touching store directly: %q (%d calls); move persistence into internal/api/service", file, got))
		case got > want:
			violations = append(violations, fmt.Sprintf("direct store call count increased in %q: got %d > ratchet %d; do not add direct store calls in api/http", file, got, want))
		case got < want:
			violations = append(violations, fmt.Sprintf("stale ratchet ceiling in %q: got %d < ratchet %d; tighten apiHTTPDirectStoreRatchet[%q] to %d", file, got, want, file, got))
		}
	}
	for _, file := range sortedKeys(expected) {
		if _, ok := actual[file]; !ok {
			violations = append(violations, fmt.Sprintf("stale apiHTTPDirectStoreRatchet entry %q: file no longer touches store directly; remove it", file))
		}
	}
	if totalCalls != ceiling {
		violations = append(violations, fmt.Sprintf("total api/http direct store calls = %d, ratchet ceiling = %d (tighten apiHTTPDirectStoreCallCeiling to %d if reduced; never increase)", totalCalls, ceiling, totalCalls))
	}
	return violations
}

// TestArch_MultiTenantToggleRatchet enforces a strict monotonic contraction
// ratchet on every non-test file across control-plane/... declaring or
// referencing MultiTenant, multiTenant, RequireTenant, DefaultTenantID, or
// defaultTenantID (PRODUCT.md Invariant #4).
func TestArch_MultiTenantToggleRatchet(t *testing.T) {
	pkgs := loadControlPlanePackages(t)
	cpRoot, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatalf("resolve control-plane root: %v", err)
	}

	foundSet := make(map[string]struct{})
	for _, pkg := range pkgs {
		for i, file := range pkg.Syntax {
			if i >= len(pkg.CompiledGoFiles) {
				continue
			}
			hasToggle := false
			ast.Inspect(file, func(n ast.Node) bool {
				if hasToggle {
					return false
				}
				if ident, ok := n.(*ast.Ident); ok && legacyMultiTenantSymbols[ident.Name] {
					hasToggle = true
					return false
				}
				return true
			})
			if !hasToggle {
				continue
			}
			rel, relErr := filepath.Rel(cpRoot, pkg.CompiledGoFiles[i])
			if relErr != nil {
				t.Fatalf("rel path for %s: %v", pkg.CompiledGoFiles[i], relErr)
			}
			foundSet[filepath.ToSlash(rel)] = struct{}{}
		}
	}

	actual := sortedKeys(foundSet)
	violations := evaluateFileListRatchet(actual, multiTenantToggleRatchetFiles, "multiTenantToggleRatchetFiles")
	if len(violations) > 0 {
		t.Fatalf("MultiTenant toggle ratchet failed (%d files):\n- %s", len(actual), strings.Join(violations, "\n- "))
	}

	t.Run("RatchetFailsClosed", func(t *testing.T) {
		errs := evaluateFileListRatchet(
			[]string{"a.go", "new.go"},
			[]string{"a.go", "cleaned.go"},
			"testRatchet",
		)
		if len(errs) != 2 {
			t.Fatalf("expected 2 ratchet violations (new file + stale file), got %d: %v", len(errs), errs)
		}
	})
}

func evaluateFileListRatchet(actual, allowlist []string, listName string) []string {
	var violations []string
	if !sort.StringsAreSorted(allowlist) {
		violations = append(violations, listName+" must be strictly sorted")
	}
	actualSet := make(map[string]bool, len(actual))
	for _, f := range actual {
		actualSet[f] = true
	}
	allowSet := make(map[string]bool, len(allowlist))
	for _, f := range allowlist {
		if allowSet[f] {
			violations = append(violations, fmt.Sprintf("duplicate entry %q in %s", f, listName))
		}
		allowSet[f] = true
	}
	for _, f := range actual {
		if !allowSet[f] {
			violations = append(violations, fmt.Sprintf("new legacy MultiTenant/DefaultTenantID reference in %q (not in %s)", f, listName))
		}
	}
	for _, f := range allowlist {
		if !actualSet[f] {
			violations = append(violations, fmt.Sprintf("stale entry %q in %s: file is now clean; remove it", f, listName))
		}
	}
	return violations
}

// TestArch_AuthAndCSRFLoopholeRejection proves via go/types + AST on synthetic
// route registrations that the auth/CSRF resolver rejects every previously
// exploitable loophole (Authenticate, RequireOrigin-only, spoofed local
// wrapper names, partial bypass branches, Protect{RequireCSRF: false}) while
// accepting genuine typed wrappers.
func TestArch_AuthAndCSRFLoopholeRejection(t *testing.T) {
	const src = `package apihttp

import "net/http"

type RouteSecurityOptions struct {
	RequireCSRF bool
}

type Authenticator struct{}

func (*Authenticator) Authenticate(next http.Handler) http.Handler         { return next }
func (*Authenticator) RequireOrigin(next http.Handler) http.Handler        { return next }
func (*Authenticator) RequireOperator(next http.Handler) http.Handler      { return next }
func (*Authenticator) RequireApprover(bool) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler { return next }
}
func (*Authenticator) Protect(next http.Handler, _ RouteSecurityOptions) http.Handler { return next }

func register(mux *http.ServeMux, auth *Authenticator, devMode bool, h http.HandlerFunc) {
	fakeProtect := func(fn http.HandlerFunc) http.Handler { return fn }
	partialBypass := func(fn http.HandlerFunc) http.Handler {
		if devMode {
			return fn
		}
		return auth.RequireOperator(fn)
	}
	realProtect := func(fn http.HandlerFunc, csrf bool) http.Handler {
		return auth.Protect(fn, RouteSecurityOptions{RequireCSRF: csrf})
	}
	realMutation := func(fn http.HandlerFunc) http.Handler {
		if auth == nil {
			return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(http.StatusUnauthorized)
			})
		}
		return auth.RequireOrigin(auth.RequireOperator(fn))
	}
	overrideRole := auth.RequireApprover(true)
	wsPost := auth.Authenticate(http.HandlerFunc(h))

	mux.Handle("POST /loophole/authenticate", auth.Authenticate(h))
	mux.Handle("POST /loophole/origin-only", auth.RequireOrigin(h))
	mux.Handle("POST /loophole/fake-protect", fakeProtect(h))
	mux.Handle("POST /loophole/partial-bypass", partialBypass(h))
	mux.Handle("POST /loophole/wspost", wsPost)
	mux.Handle("POST /loophole/protect-no-csrf", realProtect(h, false))
	mux.Handle("POST /valid/protect-csrf", realProtect(h, true))
	mux.Handle("POST /valid/mutation", realMutation(h))
	mux.Handle("POST /valid/curried-override", auth.RequireOrigin(overrideRole(h)))
}
`
	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, "synthetic.go", src, 0)
	if err != nil {
		t.Fatalf("parse synthetic: %v", err)
	}
	info := &types.Info{
		Types:      make(map[ast.Expr]types.TypeAndValue),
		Defs:       make(map[*ast.Ident]types.Object),
		Uses:       make(map[*ast.Ident]types.Object),
		Selections: make(map[*ast.SelectorExpr]*types.Selection),
	}
	conf := types.Config{Importer: importer.Default()}
	tp, err := conf.Check(apiHTTPPkgPath, fset, []*ast.File{file}, info)
	if err != nil {
		t.Fatalf("typecheck synthetic: %v", err)
	}
	pkg := &packages.Package{
		PkgPath:   apiHTTPPkgPath,
		Fset:      fset,
		Syntax:    []*ast.File{file},
		Types:     tp,
		TypesInfo: info,
	}
	idx := newPkgExprIndex(pkg)

	want := map[string]struct {
		auth bool
		csrf bool
	}{
		"POST /loophole/authenticate":    {auth: false, csrf: false},
		"POST /loophole/origin-only":     {auth: false, csrf: true},
		"POST /loophole/fake-protect":    {auth: false, csrf: false},
		"POST /loophole/partial-bypass":  {auth: false, csrf: false},
		"POST /loophole/wspost":          {auth: false, csrf: false},
		"POST /loophole/protect-no-csrf": {auth: true, csrf: false},
		"POST /valid/protect-csrf":       {auth: true, csrf: true},
		"POST /valid/mutation":           {auth: true, csrf: true},
		"POST /valid/curried-override":   {auth: true, csrf: true},
	}

	seen := 0
	ast.Inspect(file, func(n ast.Node) bool {
		call, ok := n.(*ast.CallExpr)
		if !ok || !isServeMuxRegistration(info, call) || len(call.Args) < 2 {
			return true
		}
		pat, ok := evalStringConstant(info, call.Args[0])
		if !ok {
			return true
		}
		exp, ok := want[pat]
		if !ok {
			t.Fatalf("unexpected synthetic route %q", pat)
		}
		seen++
		gotAuth := exprHasBlockingAuth(idx, call.Args[1], nil, nil)
		gotCSRF := exprHasCSRFWrapper(idx, call.Args[1], nil, nil)
		if gotAuth != exp.auth || gotCSRF != exp.csrf {
			t.Errorf("route %s: got (auth=%v, csrf=%v), want (auth=%v, csrf=%v)", pat, gotAuth, gotCSRF, exp.auth, exp.csrf)
		}
		return true
	})
	if seen != len(want) {
		t.Fatalf("inspected %d synthetic routes, want %d", seen, len(want))
	}
}

// TestArch_ZeroValueMultiTenantStructWiringRejection proves check 5b flags
// zero-value composite literals (`Cfg{}`) and `var cfg Cfg` declarations that
// omit `MultiTenant = true` / `RequireTenant = true`, while allowing idiomatic
// error-return zero values (`return Cfg{}, err`) and explicit constant `true`
// assignments.
func TestArch_ZeroValueMultiTenantStructWiringRejection(t *testing.T) {
	const src = `package main

import "errors"

type WireCfg struct {
	MultiTenant   bool
	RequireTenant bool
	Addr          string
}

func use(WireCfg) {}

func badZeroLitArg() {
	use(WireCfg{})
}

func badZeroLitVar() {
	c := WireCfg{}
	c.Addr = ":8080"
	use(c)
}

func badVarDecl() {
	var c WireCfg
	c.MultiTenant = true
	use(c)
}

func badConditionalAssign(flag bool) {
	c := WireCfg{}
	if flag {
		c.MultiTenant = true
		c.RequireTenant = true
	}
	use(c)
}

func okZeroLitAssigned() {
	c := WireCfg{}
	c.MultiTenant = true
	c.RequireTenant = true
	use(c)
}

func okVarDeclAssigned() {
	var c WireCfg
	c.MultiTenant = true
	c.RequireTenant = true
	use(c)
}

func okErrorReturn() (WireCfg, error) {
	return WireCfg{}, errors.New("boom")
}
`
	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, "synthetic_main.go", src, 0)
	if err != nil {
		t.Fatalf("parse synthetic main: %v", err)
	}
	info := &types.Info{
		Types:      make(map[ast.Expr]types.TypeAndValue),
		Defs:       make(map[*ast.Ident]types.Object),
		Uses:       make(map[*ast.Ident]types.Object),
		Selections: make(map[*ast.SelectorExpr]*types.Selection),
	}
	conf := types.Config{Importer: importer.Default()}
	tp, err := conf.Check(aoControlPkg, fset, []*ast.File{file}, info)
	if err != nil {
		t.Fatalf("typecheck synthetic main: %v", err)
	}
	pkg := &packages.Package{
		PkgPath:   aoControlPkg,
		Fset:      fset,
		Syntax:    []*ast.File{file},
		Types:     tp,
		TypesInfo: info,
	}
	violations := auditAOControlMultiTenantStructWiring(pkg, file, make(map[string]bool))
	// Expect exactly 7 violations:
	// - badZeroLitArg: WireCfg{} omits MultiTenant and RequireTenant (2)
	// - badZeroLitVar: WireCfg{} omits MultiTenant and RequireTenant (2)
	// - badVarDecl: var c omits RequireTenant (1)
	// - badConditionalAssign: conditional if-branch assignments do not count (2)
	// okZeroLitAssigned, okVarDeclAssigned, okErrorReturn produce 0 violations.
	if len(violations) != 7 {
		t.Fatalf("expected 7 violations from zero-value MultiTenant audit, got %d:\n- %s", len(violations), strings.Join(violations, "\n- "))
	}
}
