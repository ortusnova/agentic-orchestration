package archtest_test

import (
	"fmt"
	"go/ast"
	"go/constant"
	"go/importer"
	"go/parser"
	"go/token"
	"go/types"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"testing"

	"golang.org/x/tools/go/packages"
)

// apiHTTPDirectStoreRatchet is burned down to empty (0 files / 0 calls),
// enforcing an unconditional ban on direct Store.WithTx / Store.Read /
// Store.System calls and store/{tenant,system} imports inside
// control-plane/internal/api/http (PRODUCT.md Invariant #3).
var apiHTTPDirectStoreRatchet = map[string]int{}

// apiHTTPDirectStoreCallCeiling is burned down to 0 across all non-test files
// in control-plane/internal/api/http.
const apiHTTPDirectStoreCallCeiling = 0

// multiTenantToggleRatchetFiles is burned down to empty (0 files), enforcing an
// unconditional global AST ban across all non-test files in control-plane/...
// against declaring or referencing any legacy single-vs-multi-tenant toggle
// symbol (MultiTenant, multiTenant, RequireTenant, DefaultTenantID, defaultTenantID).
var multiTenantToggleRatchetFiles = []string{}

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
// wrapper names, partial bypass branches, local variable aliasing, methodless
// patterns, package-level http.HandleFunc, Protect{RequireCSRF: false}) while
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

type customHandler func(http.ResponseWriter, *http.Request)

func register(mux *http.ServeMux, auth *Authenticator, devMode bool, h http.HandlerFunc, ch customHandler) {
	fakeProtect := func(fn http.HandlerFunc) http.Handler { return fn }
	partialBypass := func(fn http.HandlerFunc) http.Handler {
		if devMode {
			return fn
		}
		return auth.RequireOperator(fn)
	}
	aliasBypass := func(fn http.HandlerFunc) http.Handler {
		if devMode {
			unwrapped := fn
			return unwrapped
		}
		return auth.RequireOperator(fn)
	}
	aliasClosureBypass := func(fn http.HandlerFunc) http.Handler {
		if devMode {
			unwrapped := fn
			return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				unwrapped(w, r)
			})
		}
		return auth.RequireOperator(fn)
	}
	customAliasBypass := func(fn customHandler) http.Handler {
		if devMode {
			return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				fn(w, r)
			})
		}
		return auth.RequireOperator(http.HandlerFunc(fn))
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
	mux.Handle("POST /loophole/alias-bypass", aliasBypass(h))
	mux.Handle("POST /loophole/alias-closure-bypass", aliasClosureBypass(h))
	mux.Handle("POST /loophole/custom-alias-bypass", customAliasBypass(ch))
	mux.Handle("POST /loophole/wspost", wsPost)
	mux.Handle("POST /loophole/protect-no-csrf", realProtect(h, false))
	mux.Handle("/loophole/methodless", auth.RequireOperator(h))
	http.HandleFunc("POST /loophole/default-mux", h)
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
		auth     bool
		csrf     bool
		mutating bool
	}{
		"POST /loophole/authenticate":         {auth: false, csrf: false, mutating: true},
		"POST /loophole/origin-only":          {auth: false, csrf: true, mutating: true},
		"POST /loophole/fake-protect":         {auth: false, csrf: false, mutating: true},
		"POST /loophole/partial-bypass":       {auth: false, csrf: false, mutating: true},
		"POST /loophole/alias-bypass":         {auth: false, csrf: false, mutating: true},
		"POST /loophole/alias-closure-bypass": {auth: false, csrf: false, mutating: true},
		"POST /loophole/custom-alias-bypass":  {auth: false, csrf: false, mutating: true},
		"POST /loophole/wspost":               {auth: false, csrf: false, mutating: true},
		"POST /loophole/protect-no-csrf":      {auth: true, csrf: false, mutating: true},
		"/loophole/methodless":                {auth: true, csrf: false, mutating: true},
		"POST /loophole/default-mux":          {auth: false, csrf: false, mutating: true},
		"POST /valid/protect-csrf":            {auth: true, csrf: true, mutating: true},
		"POST /valid/mutation":                {auth: true, csrf: true, mutating: true},
		"POST /valid/curried-override":        {auth: true, csrf: true, mutating: true},
	}

	seen := 0
	ast.Inspect(file, func(n ast.Node) bool {
		call, ok := n.(*ast.CallExpr)
		if !ok {
			return true
		}
		sm, ok := resolveServeMuxCall(info, call)
		if !ok {
			return true
		}
		pat, ok := evalStringConstant(info, sm.patternExpr)
		if !ok {
			return true
		}
		exp, ok := want[pat]
		if !ok {
			t.Fatalf("unexpected synthetic route %q", pat)
		}
		seen++
		gotAuth := exprHasBlockingAuth(idx, sm.handlerExpr, nil, nil)
		gotCSRF := exprHasCSRFWrapper(idx, sm.handlerExpr, nil, nil)
		gotMut := isMutatingHTTPPattern(pat)
		if gotAuth != exp.auth || gotCSRF != exp.csrf || gotMut != exp.mutating {
			t.Errorf("route %s: got (auth=%v, csrf=%v, mutating=%v), want (auth=%v, csrf=%v, mutating=%v)",
				pat, gotAuth, gotCSRF, gotMut, exp.auth, exp.csrf, exp.mutating)
		}
		return true
	})
	if seen != len(want) {
		t.Fatalf("inspected %d synthetic routes, want %d", seen, len(want))
	}
}

type syntheticImporter struct {
	base types.Importer
	pkgs map[string]*types.Package
}

func (s *syntheticImporter) Import(path string) (*types.Package, error) {
	if p, ok := s.pkgs[path]; ok {
		return p, nil
	}
	return s.base.Import(path)
}

// TestArch_WriteToEffectDeadEndRejection proves via synthetic multi-package
// type-checked Go code that:
//  1. Mounting a dead-end /api/v1/widgets resource via a transitive route
//     registrar in cmd/ao-control (RegisterWidgetRoutes -> rt.RegisterRoutes)
//     does NOT count cmd/ao-control as a runtime consumer.
//  2. Delegating CRUD handlers to 2nd-hop helpers inside api/http does NOT
//     count those helpers as runtime consumers.
//  3. Reading CatalogRepo.GetWorkClass inside POST /api/v1/widgets does NOT
//     allow dead-end WidgetRepo to piggyback on CatalogRepo's live consumer.
//  4. QueryRowContext("INSERT INTO ... RETURNING id") is classified as a write
//     method so a dead-end INSERT...RETURNING resource also fails closed.
func TestArch_WriteToEffectDeadEndRejection(t *testing.T) {
	const (
		synTenantPath = cpModulePath + "/internal/synth/store/tenant"
		synHTTPPath   = cpModulePath + "/internal/synth/api/http"
		synCmdPath    = cpModulePath + "/cmd/synth-control"
	)

	const tenantSrc = `package tenant

import (
	"context"
	"database/sql"
)

type DBTX interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

type WidgetRepo struct{ dbtx DBTX }

func (r *WidgetRepo) CreateWidget(ctx context.Context) error {
	_, err := r.dbtx.ExecContext(ctx, "INSERT INTO widgets (id) VALUES ($1)", "w1")
	return err
}

func (r *WidgetRepo) ListWidgets(ctx context.Context) error {
	rows, err := r.dbtx.QueryContext(ctx, "SELECT id FROM widgets")
	if rows != nil {
		_ = rows.Close()
	}
	return err
}

func (r *WidgetRepo) InsertWidgetAudit(ctx context.Context) error {
	q := "INSERT INTO widget_audit (id) VALUES ($1) RETURNING id"
	var id string
	return r.dbtx.QueryRowContext(ctx, q, "a1").Scan(&id)
}

type CatalogRepo struct{ dbtx DBTX }

func (r *CatalogRepo) GetWorkClass(ctx context.Context) error {
	var id string
	return r.dbtx.QueryRowContext(ctx, "SELECT id FROM workclasses").Scan(&id)
}
`

	httpSrc := fmt.Sprintf(`package apihttp

import (
	"context"
	"net/http"

	tenant %q
)

type WidgetRouter struct {
	widgets *tenant.WidgetRepo
	catalog *tenant.CatalogRepo
}

func RegisterWidgetRoutes(mux *http.ServeMux, w *tenant.WidgetRepo, c *tenant.CatalogRepo) {
	rt := &WidgetRouter{widgets: w, catalog: c}
	rt.RegisterRoutes(mux)
}

func (rt *WidgetRouter) RegisterRoutes(mux *http.ServeMux) {
	mux.HandleFunc("POST /api/v1/widgets", rt.handleCreateWidget)
	mux.HandleFunc("GET /api/v1/widgets", rt.handleListWidgets)
	mux.HandleFunc("POST /api/v1/widget-audits", rt.handleInsertAudit)
}

func (rt *WidgetRouter) handleCreateWidget(_ http.ResponseWriter, r *http.Request) {
	rt.createWidgetHelper(r.Context())
}

// 2nd-hop helper inside api/http: MUST NOT count as a non-CRUD consumer.
func (rt *WidgetRouter) createWidgetHelper(ctx context.Context) {
	_ = rt.catalog.GetWorkClass(ctx)
	_ = rt.widgets.CreateWidget(ctx)
}

func (rt *WidgetRouter) handleListWidgets(_ http.ResponseWriter, r *http.Request) {
	rt.listWidgetsHelper(r.Context())
}

// 2nd-hop helper inside api/http: MUST NOT count as a non-CRUD consumer.
func (rt *WidgetRouter) listWidgetsHelper(ctx context.Context) {
	_ = rt.widgets.ListWidgets(ctx)
}

func (rt *WidgetRouter) handleInsertAudit(_ http.ResponseWriter, r *http.Request) {
	_ = rt.widgets.InsertWidgetAudit(r.Context())
}
`, synTenantPath)

	cmdSrc := fmt.Sprintf(`package main

import (
	"context"
	"net/http"

	apihttp %q
	tenant %q
)

func wire(mux *http.ServeMux, w *tenant.WidgetRepo, c *tenant.CatalogRepo) {
	apihttp.RegisterWidgetRoutes(mux, w, c)
	_ = c.GetWorkClass(context.Background())
}
`, synHTTPPath, synTenantPath)

	fset := token.NewFileSet()
	imp := &syntheticImporter{
		base: importer.Default(),
		pkgs: make(map[string]*types.Package),
	}
	compile := func(pkgPath, filename, src string) *packages.Package {
		t.Helper()
		file, err := parser.ParseFile(fset, filename, src, 0)
		if err != nil {
			t.Fatalf("parse %s: %v", filename, err)
		}
		info := &types.Info{
			Types:      make(map[ast.Expr]types.TypeAndValue),
			Defs:       make(map[*ast.Ident]types.Object),
			Uses:       make(map[*ast.Ident]types.Object),
			Selections: make(map[*ast.SelectorExpr]*types.Selection),
		}
		conf := types.Config{Importer: imp}
		tp, err := conf.Check(pkgPath, fset, []*ast.File{file}, info)
		if err != nil {
			t.Fatalf("typecheck %s: %v", filename, err)
		}
		imp.pkgs[pkgPath] = tp
		return &packages.Package{
			PkgPath:         pkgPath,
			Fset:            fset,
			Syntax:          []*ast.File{file},
			CompiledGoFiles: []string{filename},
			Types:           tp,
			TypesInfo:       info,
		}
	}

	tenantPkg := compile(synTenantPath, "tenant.go", tenantSrc)
	httpPkg := compile(synHTTPPath, "widgets_routes.go", httpSrc)
	cmdPkg := compile(synCmdPath, "control.go", cmdSrc)

	known := indexTenantRepoMethods(tenantPkg)
	if !known["WidgetRepo.InsertWidgetAudit"].isWrite {
		t.Fatal("expected WidgetRepo.InsertWidgetAudit (QueryRowContext INSERT...RETURNING) to be classified as isWrite=true")
	}
	if known["WidgetRepo.ListWidgets"].isWrite {
		t.Fatal("expected WidgetRepo.ListWidgets (SELECT) to be classified as isWrite=false")
	}

	discovered, violations := runWriteToEffectAudit(
		[]*packages.Package{tenantPkg, httpPkg, cmdPkg},
		httpPkg, nil, tenantPkg,
		known,
		map[string]string{},
	)
	if _, ok := discovered["widgets"]; !ok {
		t.Fatalf("expected synthetic resource 'widgets' to be discovered, got %v", sortedKeys(discovered))
	}
	if _, ok := discovered["widget_audits"]; !ok {
		t.Fatalf("expected synthetic resource 'widget_audits' to be discovered, got %v", sortedKeys(discovered))
	}

	joined := strings.Join(violations, "\n")
	if !strings.Contains(joined, "dead-end Control API resource widgets") {
		t.Fatalf("expected dead-end rejection for 'widgets' (despite RegisterWidgetRoutes in cmd, 2nd-hop helpers, and CatalogRepo.GetWorkClass), got violations:\n%s", joined)
	}
	if !strings.Contains(joined, "dead-end Control API resource widget_audits") {
		t.Fatalf("expected dead-end rejection for 'widget_audits' (INSERT...RETURNING via QueryRowContext), got violations:\n%s", joined)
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

const (
	retiredOrchestratorToken = "sor" + "tie"
	retiredOrchestratorTitle = "Sor" + "tie"
)

var bannedRetiredOrchestratorSubstrings = []string{
	"x-" + retiredOrchestratorToken + "-",
	"/" + retiredOrchestratorToken + "-mcp",
	"header" + retiredOrchestratorToken,
	retiredOrchestratorToken + "-job",
	retiredOrchestratorToken + "-control",
	"." + retiredOrchestratorToken,
	retiredOrchestratorToken + "/",
	retiredOrchestratorToken + "_",
	retiredOrchestratorToken,
}

func findBannedRetiredOrchestratorPattern(s string) (string, bool) {
	lower := strings.ToLower(s)
	for _, pat := range bannedRetiredOrchestratorSubstrings {
		if strings.Contains(lower, pat) {
			return pat, true
		}
	}
	return "", false
}

func auditNoRetiredOrchestratorIdentifiers(fset *token.FileSet, info *types.Info, file *ast.File, relPath string) []string {
	var violations []string
	seen := make(map[string]struct{})
	record := func(pos token.Pos, detail string) {
		p := fset.Position(pos)
		entry := fmt.Sprintf("%s:%d: %s", relPath, p.Line, detail)
		if _, dup := seen[entry]; !dup {
			seen[entry] = struct{}{}
			violations = append(violations, entry)
		}
	}

	ast.Inspect(file, func(n ast.Node) bool {
		switch node := n.(type) {
		case *ast.Ident:
			if pat, ok := findBannedRetiredOrchestratorPattern(node.Name); ok {
				record(node.Pos(), fmt.Sprintf("banned retired orchestrator identifier %q (matched %q)", node.Name, pat))
			}
		case *ast.BasicLit:
			if node.Kind == token.STRING {
				if val, err := strconv.Unquote(node.Value); err == nil {
					if pat, ok := findBannedRetiredOrchestratorPattern(val); ok {
						record(node.Pos(), fmt.Sprintf("banned retired orchestrator string literal %q (matched %q)", val, pat))
					}
				}
			}
		}
		// Always evaluate constant string expressions (including *ast.Ident and
		// *ast.SelectorExpr references to aliased constants) outside the type switch.
		if expr, ok := n.(ast.Expr); ok && info != nil {
			if tv, ok := info.Types[expr]; ok && tv.Value != nil && tv.Value.Kind() == constant.String {
				val := constant.StringVal(tv.Value)
				if pat, ok := findBannedRetiredOrchestratorPattern(val); ok {
					record(expr.Pos(), fmt.Sprintf("banned retired orchestrator constant string %q (matched %q)", val, pat))
				}
			}
		}
		return true
	})

	sort.Strings(violations)
	return violations
}

// TestArch_NoRetiredOrchestratorIdentifiers fails closed if any non-test Go file
// in control-plane/... or worker-daemon/... defines or references identifiers,
// string literals, or constant string values naming the retired orchestrator.
func TestArch_NoRetiredOrchestratorIdentifiers(t *testing.T) {
	pkgs := loadControlPlanePackages(t)
	cpRoot, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatalf("resolve control-plane root: %v", err)
	}
	repoRoot := filepath.Dir(cpRoot)

	var violations []string
	auditModule := func(modPkgs []*packages.Package) {
		for _, pkg := range modPkgs {
			for i, file := range pkg.Syntax {
				if i >= len(pkg.CompiledGoFiles) {
					continue
				}
				rel, relErr := filepath.Rel(repoRoot, pkg.CompiledGoFiles[i])
				if relErr != nil {
					t.Fatalf("rel path for %s: %v", pkg.CompiledGoFiles[i], relErr)
				}
				violations = append(violations, auditNoRetiredOrchestratorIdentifiers(pkg.Fset, pkg.TypesInfo, file, filepath.ToSlash(rel))...)
			}
		}
	}

	auditModule(pkgs)

	wdRoot := filepath.Join(repoRoot, "worker-daemon")
	wdPkgs, err := packages.Load(&packages.Config{
		Mode: packages.NeedName |
			packages.NeedFiles |
			packages.NeedCompiledGoFiles |
			packages.NeedImports |
			packages.NeedSyntax |
			packages.NeedTypes |
			packages.NeedTypesInfo,
		Dir:   wdRoot,
		Tests: false,
	}, "./...")
	if err != nil {
		t.Fatalf("load worker-daemon packages: %v", err)
	}
	for _, pkg := range wdPkgs {
		for _, pkgErr := range pkg.Errors {
			t.Fatalf("worker-daemon package error in %s: %v", pkg.PkgPath, pkgErr)
		}
	}
	auditModule(wdPkgs)

	if len(violations) > 0 {
		t.Fatalf("retired orchestrator identifiers found in non-test files:\n- %s", strings.Join(violations, "\n- "))
	}

	t.Run("FailsClosedOnSyntheticViolations", func(t *testing.T) {
		src := fmt.Sprintf(`package synth

const (
	Header%sDispatchID = "X-AO-Dispatch-ID"
	badIdentityHeader  = "X-" + "%s-Worker-Identity"
	badMCPPath         = "/%s-mcp/mcp"
	badJobRealm        = "Bearer realm=\"%s-job\""
	badControlRealm    = "Bearer realm=\"%s-control\""
	badBranchPrefix    = "%s/"
	badEnvVar          = "%s_GITHUB_API"
	okAOHeader         = "X-AO-Worker-Identity"
	okBranchPrefix     = "ao/"
)
`,
			retiredOrchestratorTitle,
			retiredOrchestratorTitle,
			retiredOrchestratorToken,
			retiredOrchestratorToken,
			retiredOrchestratorToken,
			retiredOrchestratorToken,
			strings.ToUpper(retiredOrchestratorToken),
		)
		fset := token.NewFileSet()
		file, err := parser.ParseFile(fset, "synth.go", src, 0)
		if err != nil {
			t.Fatalf("parse synthetic: %v", err)
		}
		info := &types.Info{
			Types: make(map[ast.Expr]types.TypeAndValue),
		}
		conf := types.Config{Importer: importer.Default()}
		if _, err := conf.Check("synth", fset, []*ast.File{file}, info); err != nil {
			t.Fatalf("typecheck synthetic: %v", err)
		}
		got := auditNoRetiredOrchestratorIdentifiers(fset, info, file, "synth.go")
		joined := strings.Join(got, "\n")
		for _, want := range []string{
			"header" + retiredOrchestratorToken,
			"x-" + retiredOrchestratorToken + "-",
			"/" + retiredOrchestratorToken + "-mcp",
			retiredOrchestratorToken + "-job",
			retiredOrchestratorToken + "-control",
			retiredOrchestratorToken + "/",
			retiredOrchestratorToken + "_",
		} {
			if !strings.Contains(joined, want) {
				t.Errorf("expected synthetic audit to catch %q; got:\n%s", want, joined)
			}
		}
		if strings.Contains(joined, "okAOHeader") || strings.Contains(joined, "okBranchPrefix") {
			t.Errorf("synthetic audit falsely flagged allowed constants:\n%s", joined)
		}

		// Also prove that benignly-named aliased constant identifiers (*ast.Ident
		// and *ast.SelectorExpr) whose evaluated constant value contains a banned
		// retired orchestrator pattern fail closed even when the audited file
		// contains zero literal banned strings or banned identifier names.
		defSrc := fmt.Sprintf("package defpkg\nconst BenignHeader = \"X-%s-Worker-Identity\"\n", retiredOrchestratorTitle)
		const useSrc = `package usepkg
import "defpkg"
func UseBenignAlias() string {
	const localAlias = defpkg.BenignHeader
	return localAlias
}
`
		fset2 := token.NewFileSet()
		defFile, err := parser.ParseFile(fset2, "def.go", defSrc, 0)
		if err != nil {
			t.Fatalf("parse def: %v", err)
		}
		useFile, err := parser.ParseFile(fset2, "use.go", useSrc, 0)
		if err != nil {
			t.Fatalf("parse use: %v", err)
		}
		imp := &syntheticImporter{base: importer.Default(), pkgs: make(map[string]*types.Package)}
		defPkg, err := (&types.Config{Importer: imp}).Check("defpkg", fset2, []*ast.File{defFile}, &types.Info{})
		if err != nil {
			t.Fatalf("typecheck defpkg: %v", err)
		}
		imp.pkgs["defpkg"] = defPkg
		useInfo := &types.Info{
			Types:      make(map[ast.Expr]types.TypeAndValue),
			Defs:       make(map[*ast.Ident]types.Object),
			Uses:       make(map[*ast.Ident]types.Object),
			Selections: make(map[*ast.SelectorExpr]*types.Selection),
		}
		if _, err := (&types.Config{Importer: imp}).Check("usepkg", fset2, []*ast.File{useFile}, useInfo); err != nil {
			t.Fatalf("typecheck usepkg: %v", err)
		}
		aliasViolations := auditNoRetiredOrchestratorIdentifiers(fset2, useInfo, useFile, "use.go")
		if len(aliasViolations) == 0 || !strings.Contains(strings.Join(aliasViolations, "\n"), "x-"+retiredOrchestratorToken+"-") {
			t.Fatalf("expected aliased constant ident/selector to fail closed, got: %v", aliasViolations)
		}
	})
}

func TestArch_SealedPrincipalAndAuthBoundariesSynthetic(t *testing.T) {
	const domainPkgPath = cpModulePath + "/internal/api/domain"
	const fakeDomainSrc = `package domain

import "context"

type TenantID string
type Role string
type VerifiedPrincipalClaims struct{}
type Principal struct{ verified bool }

func NewVerifiedPrincipal(VerifiedPrincipalClaims) (Principal, error) { return Principal{verified: true}, nil }
func ContextWithVerifiedPrincipal(ctx context.Context, _ Principal) context.Context { return ctx }
func (p Principal) WithTenantAndRoles(TenantID, []Role) (Principal, error) { return p, nil }
func (p Principal) IsAuthenticated() bool { return p.verified }
`

	// Case 1: function-value alias, parenthesized call, callback indirection,
	// method call, method value, and method expression from a non-auth package.
	const bypassSrc = `package evil
import (
	"context"
	domain "` + domainPkgPath + `"
)
func take(fn func(context.Context, domain.Principal) context.Context) { _ = fn }
func AttemptBypasses(ctx context.Context, p domain.Principal) {
	forge := domain.NewVerifiedPrincipal
	_, _ = forge(domain.VerifiedPrincipalClaims{})
	_ = (domain.ContextWithVerifiedPrincipal)(ctx, p)
	take(domain.ContextWithVerifiedPrincipal)
	_, _ = p.WithTenantAndRoles("t1", nil)
	rebindVal := p.WithTenantAndRoles
	_, _ = rebindVal("t2", nil)
	rebindExpr := domain.Principal.WithTenantAndRoles
	_, _ = rebindExpr(p, "t3", nil)
	// Allowed read-only inspection must NOT be flagged.
	_ = p.IsAuthenticated()
}
`

	// Case 2: dot-import bypass.
	const dotImportSrc = `package evildot
import (
	"context"
	. "` + domainPkgPath + `"
)
func AttemptDotImport(ctx context.Context) {
	p, _ := NewVerifiedPrincipal(VerifiedPrincipalClaims{})
	_ = ContextWithVerifiedPrincipal(ctx, p)
}
`

	fset := token.NewFileSet()
	domFile, err := parser.ParseFile(fset, "domain.go", fakeDomainSrc, 0)
	if err != nil {
		t.Fatalf("parse fake domain: %v", err)
	}
	imp := &syntheticImporter{base: importer.Default(), pkgs: make(map[string]*types.Package)}
	domPkg, err := (&types.Config{Importer: imp}).Check(domainPkgPath, fset, []*ast.File{domFile}, &types.Info{})
	if err != nil {
		t.Fatalf("typecheck fake domain: %v", err)
	}
	imp.pkgs[domainPkgPath] = domPkg

	checkSrc := func(filename, pkgPath, src string) []string {
		t.Helper()
		file, parseErr := parser.ParseFile(fset, filename, src, 0)
		if parseErr != nil {
			t.Fatalf("parse %s: %v", filename, parseErr)
		}
		info := &types.Info{
			Types:      make(map[ast.Expr]types.TypeAndValue),
			Defs:       make(map[*ast.Ident]types.Object),
			Uses:       make(map[*ast.Ident]types.Object),
			Selections: make(map[*ast.SelectorExpr]*types.Selection),
		}
		if _, checkErr := (&types.Config{Importer: imp}).Check(pkgPath, fset, []*ast.File{file}, info); checkErr != nil {
			t.Fatalf("typecheck %s: %v", filename, checkErr)
		}
		return auditSealedPrincipalReferences(fset, info)
	}

	bypassViolations := checkSrc("evil.go", cpModulePath+"/internal/evil", bypassSrc)
	// Expect 6 distinct forbidden references in evil.go:
	// 1. forge := domain.NewVerifiedPrincipal
	// 2. (domain.ContextWithVerifiedPrincipal)(ctx, p)
	// 3. take(domain.ContextWithVerifiedPrincipal)
	// 4. p.WithTenantAndRoles("t1", nil)
	// 5. rebindVal := p.WithTenantAndRoles
	// 6. rebindExpr := domain.Principal.WithTenantAndRoles
	if len(bypassViolations) != 6 {
		t.Fatalf("expected 6 violations in evil.go, got %d:\n- %s", len(bypassViolations), strings.Join(bypassViolations, "\n- "))
	}
	joined := strings.Join(bypassViolations, "\n")
	for _, want := range []string{
		domainPkgPath + ".NewVerifiedPrincipal",
		domainPkgPath + ".ContextWithVerifiedPrincipal",
		domainPkgPath + ".Principal.WithTenantAndRoles",
	} {
		if !strings.Contains(joined, want) {
			t.Errorf("expected bypass audit to catch %q; got:\n%s", want, joined)
		}
	}
	if strings.Contains(joined, "IsAuthenticated") {
		t.Errorf("bypass audit falsely flagged IsAuthenticated:\n%s", joined)
	}

	dotViolations := checkSrc("evildot.go", cpModulePath+"/internal/evildot", dotImportSrc)
	if len(dotViolations) != 2 {
		t.Fatalf("expected 2 violations for dot-import bypass, got %d:\n- %s", len(dotViolations), strings.Join(dotViolations, "\n- "))
	}
}

func TestArch_TypedRouterCSRFEnforcementSynthetic(t *testing.T) {
	const src = `package apihttp

import "net/http"

type RouteSecurity struct {
	CSRFExempt        bool
	CSRFExemptReason  string
	SkipTenantContext bool
}

type RouteSecurityAlias = RouteSecurity

type TypedRouter struct{}

func (*TypedRouter) HandleTenant(string, RouteSecurity, http.Handler)         {}
func (*TypedRouter) HandleTenantFunc(string, RouteSecurity, http.HandlerFunc) {}
func (*TypedRouter) HandlePublic(string, string, http.Handler)                {}
func (*TypedRouter) HandlePublicFunc(string, string, http.HandlerFunc)        {}

type RouterAlias = TypedRouter
type embeddedRouter struct{ *TypedRouter }
type otherType struct{}

func (*otherType) HandleTenant() {}

type MuxAlias = http.ServeMux
type embeddedMux struct{ *http.ServeMux }

func register(
	tr *TypedRouter,
	alias *RouterAlias,
	emb *embeddedRouter,
	mux *http.ServeMux,
	muxAlias *MuxAlias,
	embMux *embeddedMux,
	dynamicSec RouteSecurity,
	flag bool,
	h http.HandlerFunc,
) {
	tr.HandleTenantFunc("POST /valid/default", RouteSecurity{}, h)
	tr.HandleTenantFunc("POST /valid/explicit-false", RouteSecurity{CSRFExempt: false, SkipTenantContext: false}, h)
	tr.HandleTenantFunc("POST /valid/sec-alias", RouteSecurityAlias{}, h)
	tr.HandleTenantFunc("POST /loophole/csrf-exempt", RouteSecurity{CSRFExempt: true, CSRFExemptReason: "reason"}, h)
	tr.HandleTenantFunc("POST /loophole/non-const-csrf", RouteSecurity{CSRFExempt: flag}, h)
	tr.HandleTenantFunc("POST /loophole/skip-tenant", RouteSecurity{SkipTenantContext: true}, h)
	tr.HandleTenantFunc("POST /loophole/non-const-skip-tenant", RouteSecurity{SkipTenantContext: flag}, h)
	tr.HandleTenantFunc("POST /loophole/dynamic-sec", dynamicSec, h)
	tr.HandleTenantFunc("POST /loophole/positional", RouteSecurity{false, "", false}, h)
	tr.HandlePublicFunc("POST /public/route", "justified", h)

	// Alias, embedded, and method-expression TypedRouter bypasses MUST be caught.
	alias.HandlePublicFunc("GET /bypass/router-alias-public", "alias", h)
	alias.HandleTenantFunc("POST /bypass/router-alias-tenant", RouteSecurity{SkipTenantContext: true}, h)
	emb.HandlePublicFunc("GET /bypass/embedded-router-public", "embedded", h)
	emb.HandleTenantFunc("POST /bypass/embedded-router-tenant", RouteSecurity{CSRFExempt: true, CSRFExemptReason: "r"}, h)
	(*TypedRouter).HandlePublicFunc(tr, "GET /bypass/method-expr-public", "method-expr", h)
	(*TypedRouter).HandleTenantFunc(tr, "POST /bypass/method-expr-tenant", RouteSecurity{SkipTenantContext: true}, h)

	// Alias, embedded, and method-expression ServeMux bypasses MUST be caught.
	muxAlias.HandleFunc("GET /bypass/mux-alias", h)
	embMux.Handle("GET /bypass/mux-embedded", h)
	(*http.ServeMux).HandleFunc(mux, "GET /bypass/mux-method-expr", h)
}

func rogueFunc() {}
`
	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, "synthetic_typed.go", src, 0)
	if err != nil {
		t.Fatalf("parse synthetic: %v", err)
	}
	info := &types.Info{
		Types:      make(map[ast.Expr]types.TypeAndValue),
		Defs:       make(map[*ast.Ident]types.Object),
		Uses:       make(map[*ast.Ident]types.Object),
		Selections: make(map[*ast.SelectorExpr]*types.Selection),
	}
	if _, err := (&types.Config{Importer: importer.Default()}).Check(apiHTTPPkgPath, fset, []*ast.File{file}, info); err != nil {
		t.Fatalf("typecheck synthetic: %v", err)
	}

	wantTyped := map[string]struct {
		isTenant       bool
		defaultCSRF    bool
		enforcesTenant bool
	}{
		"POST /valid/default":                  {isTenant: true, defaultCSRF: true, enforcesTenant: true},
		"POST /valid/explicit-false":           {isTenant: true, defaultCSRF: true, enforcesTenant: true},
		"POST /valid/sec-alias":                {isTenant: true, defaultCSRF: true, enforcesTenant: true},
		"POST /loophole/csrf-exempt":           {isTenant: true, defaultCSRF: false, enforcesTenant: true},
		"POST /loophole/non-const-csrf":        {isTenant: true, defaultCSRF: false, enforcesTenant: true},
		"POST /loophole/skip-tenant":           {isTenant: true, defaultCSRF: true, enforcesTenant: false},
		"POST /loophole/non-const-skip-tenant": {isTenant: true, defaultCSRF: true, enforcesTenant: false},
		"POST /loophole/dynamic-sec":           {isTenant: true, defaultCSRF: false, enforcesTenant: false},
		"POST /loophole/positional":            {isTenant: true, defaultCSRF: false, enforcesTenant: false},
		"POST /public/route":                   {isTenant: false, defaultCSRF: false, enforcesTenant: false},
		"GET /bypass/router-alias-public":      {isTenant: false, defaultCSRF: false, enforcesTenant: false},
		"POST /bypass/router-alias-tenant":     {isTenant: true, defaultCSRF: true, enforcesTenant: false},
		"GET /bypass/embedded-router-public":   {isTenant: false, defaultCSRF: false, enforcesTenant: false},
		"POST /bypass/embedded-router-tenant":  {isTenant: true, defaultCSRF: false, enforcesTenant: true},
		"GET /bypass/method-expr-public":       {isTenant: false, defaultCSRF: false, enforcesTenant: false},
		"POST /bypass/method-expr-tenant":      {isTenant: true, defaultCSRF: true, enforcesTenant: false},
	}

	wantRawMux := map[string]bool{
		"GET /bypass/mux-alias":       true,
		"GET /bypass/mux-embedded":    true,
		"GET /bypass/mux-method-expr": true,
	}

	seenTyped := 0
	seenRawMux := 0
	ast.Inspect(file, func(n ast.Node) bool {
		call, ok := n.(*ast.CallExpr)
		if !ok {
			return true
		}
		if sm, ok := resolveServeMuxCall(info, call); ok {
			pat, ok := evalStringConstant(info, sm.patternExpr)
			if !ok {
				t.Fatalf("expected constant ServeMux pattern, got %s", types.ExprString(sm.patternExpr))
			}
			if !wantRawMux[pat] {
				t.Fatalf("unexpected synthetic ServeMux route %q", pat)
			}
			seenRawMux++
			return true
		}
		tr, ok := resolveTypedRouterCall(info, call)
		if !ok {
			return true
		}
		pat, ok := evalStringConstant(info, tr.patternExpr)
		if !ok {
			t.Fatalf("expected constant TypedRouter pattern, got %s", types.ExprString(tr.patternExpr))
		}
		exp, exists := wantTyped[pat]
		if !exists {
			t.Fatalf("unexpected synthetic TypedRouter route %q", pat)
		}
		seenTyped++
		gotCSRF := false
		gotTenant := false
		if tr.isTenant {
			gotCSRF = routeSecurityEnforcesDefaultCSRF(info, tr.policyExpr)
			gotTenant = routeSecurityEnforcesTenantContext(info, tr.policyExpr)
		}
		if tr.isTenant != exp.isTenant || gotCSRF != exp.defaultCSRF || gotTenant != exp.enforcesTenant {
			t.Errorf("route %s: got (isTenant=%v, defaultCSRF=%v, enforcesTenant=%v), want (isTenant=%v, defaultCSRF=%v, enforcesTenant=%v)",
				pat, tr.isTenant, gotCSRF, gotTenant, exp.isTenant, exp.defaultCSRF, exp.enforcesTenant)
		}
		return true
	})
	if seenTyped != len(wantTyped) {
		t.Fatalf("audited %d synthetic TypedRouter routes, want %d", seenTyped, len(wantTyped))
	}
	if seenRawMux != len(wantRawMux) {
		t.Fatalf("audited %d synthetic raw ServeMux routes, want %d", seenRawMux, len(wantRawMux))
	}

	// Verify enclosingTypedRouterMethod matches ONLY (*TypedRouter) methods,
	// rejecting package-level functions and identically named methods on other types.
	typedMethods := 0
	for _, decl := range file.Decls {
		name, ok := enclosingTypedRouterMethod(info, decl)
		if ok {
			typedMethods++
			switch name {
			case "HandleTenant", "HandleTenantFunc", "HandlePublic", "HandlePublicFunc":
			default:
				t.Errorf("unexpected TypedRouter method %q", name)
			}
		}
	}
	if typedMethods != 4 {
		t.Fatalf("enclosingTypedRouterMethod matched %d decls, want 4", typedMethods)
	}
}
