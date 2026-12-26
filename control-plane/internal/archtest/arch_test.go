package archtest_test

import (
	"go/ast"
	"go/constant"
	"go/types"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"sync"
	"testing"

	"golang.org/x/tools/go/packages"
)

const (
	cpModulePath    = "github.com/ortusnova/agentic-orchestration/control-plane"
	apiHTTPPkgPath  = cpModulePath + "/internal/api/http"
	apiStorePkgPath = cpModulePath + "/internal/api/store"
	tenantStorePath = apiStorePkgPath + "/tenant"
	systemStorePath = apiStorePkgPath + "/system"
	apiServicePath  = cpModulePath + "/internal/api/service"
	adminPkgPath    = cpModulePath + "/internal/admin"
	aoControlPkg    = cpModulePath + "/cmd/ao-control"
)

// trackedWriteToEffectGaps is intentionally empty: every persisted Control API
// catalog/flow/metering resource now has a live non-CRUD runtime consumer.
// Any newly added dead-end resource fails closed immediately.
var trackedWriteToEffectGaps = map[string]string{}

// explicitPublicOrCustomAuthRoutes is the CODEOWNERS-reviewed allowlist of
// HTTP routes in control-plane/internal/api/http that intentionally do not use
// Authenticator.Protect / Authenticator.Require* middleware at mux registration
// time because they are public auth discovery/login endpoints, fail-closed 503
// stubs, or perform route-specific cryptographic/token verification internally.
var explicitPublicOrCustomAuthRoutes = map[string]string{
	"GET /api/auth/mode":                     "public auth mode discovery",
	"GET /api/about":                         "public version/about metadata",
	"GET /api/auth/login":                    "public OIDC login initiation",
	"GET /api/auth/callback":                 "public OIDC authorization code callback",
	"GET /api/v1/acp":                        "503 disabled-gateway stub branch (enabled branch uses RequireOrigin+RequireOperator)",
	"POST /api/v1/webhooks/forge":            "fail-closed HMAC webhook signature verification in ForgeSyncService",
	"POST /api/v1/webhooks/{forge}":          "fail-closed HMAC webhook signature verification in ForgeSyncService",
	"GET /api/v1/planning-store/snapshot":    "worker/operator auth verified inside handlePlanningStoreSnapshot",
	"POST /api/v1/sessions/{id}/commands":    "dual human CSRF+RBAC and worker session-token verification in handler",
	"POST /api/v1/sessions/{id}/escalate":    "dual human CSRF+RBAC and worker session-token verification in handler",
	"POST /api/v1/sessions/{id}/broker":      "dual human CSRF+RBAC and acp-broker session-token verification in handler",
	"POST /mcp/workstream":                   "worker identity / Authenticator dispatch wrapper in RegisterMCPRoutes",
	"POST /api/v1/telemetry/otlp/v1/traces":  "control-token / attempt-grant / Authenticator verification in OTLP relay",
	"POST /api/v1/telemetry/otlp/v1/metrics": "control-token / attempt-grant / Authenticator verification in OTLP relay",
	"POST /api/v1/telemetry/otlp/v1/logs":    "control-token / attempt-grant / Authenticator verification in OTLP relay",
}

var (
	loadOnce     sync.Once
	cachedPkgs   []*packages.Package
	cachedErrMsg string
)

func loadControlPlanePackages(t *testing.T) []*packages.Package {
	t.Helper()
	loadOnce.Do(func() {
		cpRoot, err := filepath.Abs(filepath.Join("..", ".."))
		if err != nil {
			cachedErrMsg = "resolve control-plane root: " + err.Error()
			return
		}
		cfg := &packages.Config{
			Mode: packages.NeedName |
				packages.NeedFiles |
				packages.NeedCompiledGoFiles |
				packages.NeedImports |
				packages.NeedSyntax |
				packages.NeedTypes |
				packages.NeedTypesInfo,
			Dir:   cpRoot,
			Tests: false,
		}
		pkgs, err := packages.Load(cfg, "./...")
		if err != nil {
			cachedErrMsg = "packages.Load(./...): " + err.Error()
			return
		}
		var errs []string
		for _, p := range pkgs {
			for _, e := range p.Errors {
				errs = append(errs, p.PkgPath+": "+e.Error())
			}
		}
		if len(errs) > 0 {
			cachedErrMsg = "package load errors:\n" + strings.Join(errs, "\n")
			return
		}
		cachedPkgs = pkgs
	})
	if cachedErrMsg != "" {
		t.Fatal(cachedErrMsg)
	}
	if len(cachedPkgs) == 0 {
		t.Fatal("loaded 0 packages under control-plane/...")
	}
	return cachedPkgs
}

// TestArch_WriteToEffectNoDeadEndCatalogResources enforces PRODUCT.md Invariant #9
// using full Go type resolution: every persisted catalog, flow, or metering
// resource exposed via Control API HTTP routes must have at least one non-CRUD
// runtime consumer in control-plane/ (or be explicitly tracked as an open gap,
// failing closed if a new dead-end is added or a tracked gap becomes stale).
func TestArch_WriteToEffectNoDeadEndCatalogResources(t *testing.T) {
	pkgs := loadControlPlanePackages(t)

	var httpPkg, svcPkg *packages.Package
	for _, p := range pkgs {
		switch p.PkgPath {
		case apiHTTPPkgPath:
			httpPkg = p
		case apiServicePath:
			svcPkg = p
		}
	}
	if httpPkg == nil {
		t.Fatalf("package %s not found", apiHTTPPkgPath)
	}

	funcDecls := indexFuncDecls(httpPkg)
	svcFuncDecls := map[*types.Func]*ast.FuncDecl{}
	var svcInfo *types.Info
	if svcPkg != nil {
		svcFuncDecls = indexFuncDecls(svcPkg)
		svcInfo = svcPkg.TypesInfo
	}
	discovered := discoverCatalogResourceMethods(httpPkg, funcDecls, svcInfo, svcFuncDecls)
	if len(discovered) == 0 {
		t.Fatal("discovered 0 catalog/metering/flow resources in api/http; route discovery failed")
	}

	// Find all live runtime consumers of tenant repo methods across non-test
	// control-plane packages, excluding store implementations, CRUD handlers,
	// wire CLI clients, and E2E probe clients.
	consumersByMethod := findRuntimeRepoMethodConsumers(pkgs)

	var violations []string
	for _, resource := range sortedKeys(discovered) {
		methods := discovered[resource]
		if len(methods) == 0 {
			violations = append(violations, "resource "+resource+" has no discovered repository method calls")
			continue
		}
		consumerSet := make(map[string]struct{})
		for m := range methods {
			for loc := range consumersByMethod[m] {
				consumerSet[loc] = struct{}{}
			}
		}
		consumers := sortedKeys(consumerSet)
		_, isTrackedGap := trackedWriteToEffectGaps[resource]
		switch {
		case len(consumers) == 0 && !isTrackedGap:
			violations = append(violations,
				"dead-end Control API resource "+resource+" calls "+strings.Join(sortedKeys(methods), ", ")+
					" in CRUD handlers but has ZERO non-CRUD runtime consumers under control-plane/")
		case len(consumers) > 0 && isTrackedGap:
			violations = append(violations,
				"stale trackedWriteToEffectGaps entry "+resource+": live runtime consumers now exist ("+
					strings.Join(consumers, ", ")+"); remove it from trackedWriteToEffectGaps and .ael/system.k")
		}
	}

	for gap := range trackedWriteToEffectGaps {
		if _, ok := discovered[gap]; !ok {
			violations = append(violations, "orphan trackedWriteToEffectGaps entry "+gap+" does not match any Control API resource")
		}
	}

	if len(violations) > 0 {
		t.Fatalf("Write-to-Effect structural audit failed:\n- %s", strings.Join(violations, "\n- "))
	}

	t.Run("AuditGapLogicFailsClosed", func(t *testing.T) {
		errs := evaluateWriteToEffectAudit(
			map[string][]string{
				"wired":       {"control-plane/cmd/ao-control/control.go"},
				"dead_end":    nil,
				"now_wired":   {"control-plane/internal/egress/egress.go"},
				"tracked_gap": nil,
			},
			map[string]string{
				"tracked_gap": "known",
				"now_wired":   "stale",
				"orphan_gap":  "unknown",
			},
		)
		if len(errs) != 3 {
			t.Fatalf("expected 3 audit violations (dead_end, stale now_wired, orphan_gap), got %d: %v", len(errs), errs)
		}
	})
}

func evaluateWriteToEffectAudit(consumersByResource map[string][]string, trackedGaps map[string]string) []string {
	var errs []string
	for _, res := range sortedKeys(consumersByResource) {
		consumers := consumersByResource[res]
		_, tracked := trackedGaps[res]
		if len(consumers) == 0 && !tracked {
			errs = append(errs, "dead-end:"+res)
		} else if len(consumers) > 0 && tracked {
			errs = append(errs, "stale-gap:"+res)
		}
	}
	for _, gap := range sortedKeys(trackedGaps) {
		if _, ok := consumersByResource[gap]; !ok {
			errs = append(errs, "orphan-gap:"+gap)
		}
	}
	return errs
}

func discoverCatalogResourceMethods(
	httpPkg *packages.Package,
	funcDecls map[*types.Func]*ast.FuncDecl,
	svcInfo *types.Info,
	svcFuncDecls map[*types.Func]*ast.FuncDecl,
) map[string]map[string]struct{} {
	resources := make(map[string]map[string]struct{})
	for _, file := range httpPkg.Syntax {
		ast.Inspect(file, func(n ast.Node) bool {
			call, ok := n.(*ast.CallExpr)
			if !ok {
				return true
			}
			if !isServeMuxRegistration(httpPkg.TypesInfo, call) || len(call.Args) < 2 {
				return true
			}
			pattern, ok := evalStringConstant(httpPkg.TypesInfo, call.Args[0])
			if !ok {
				return true
			}
			resource, tracked := classifyCatalogResource(pattern)
			if !tracked {
				return true
			}
			methods := resources[resource]
			if methods == nil {
				methods = make(map[string]struct{})
				resources[resource] = methods
			}
			for _, fn := range extractReferencedHandlers(httpPkg.TypesInfo, call.Args[1]) {
				decl := funcDecls[fn]
				if decl == nil || decl.Body == nil {
					continue
				}
				collectTenantRepoMethodsInBlock(httpPkg.TypesInfo, decl.Body, methods, svcInfo, svcFuncDecls)
			}
			return true
		})
	}
	return resources
}

func classifyCatalogResource(pattern string) (string, bool) {
	fields := strings.Fields(pattern)
	path := pattern
	if len(fields) >= 2 {
		path = fields[1]
	}
	var rest string
	switch {
	case strings.HasPrefix(path, "/api/v1/catalog/"):
		rest = strings.TrimPrefix(path, "/api/v1/catalog/")
	case strings.HasPrefix(path, "/api/v1/metering/"):
		rest = strings.TrimPrefix(path, "/api/v1/metering/")
	case path == "/api/v1/flows" || strings.HasPrefix(path, "/api/v1/flows/"):
		return "flows", true
	default:
		return "", false
	}
	seg, _, _ := strings.Cut(strings.Trim(rest, "/"), "/")
	if seg == "" || strings.HasPrefix(seg, "{") {
		return "", false
	}
	return strings.ReplaceAll(seg, "-", "_"), true
}

func collectTenantRepoMethodsInBlock(
	info *types.Info,
	node ast.Node,
	out map[string]struct{},
	svcInfo *types.Info,
	svcFuncDecls map[*types.Func]*ast.FuncDecl,
) {
	ast.Inspect(node, func(n ast.Node) bool {
		call, ok := n.(*ast.CallExpr)
		if !ok {
			return true
		}
		if key, ok := resolvedTenantRepoMethod(info, call); ok {
			out[key] = struct{}{}
			return true
		}
		// Follow 1 hop from thin api_http controllers into injectable api_service methods.
		if svcInfo != nil {
			if sel, ok := call.Fun.(*ast.SelectorExpr); ok {
				if selection := info.Selections[sel]; selection != nil {
					if fn, ok := selection.Obj().(*types.Func); ok && fn.Pkg() != nil && fn.Pkg().Path() == apiServicePath {
						if decl := svcFuncDecls[fn]; decl != nil && decl.Body != nil {
							collectTenantRepoMethodsInBlock(svcInfo, decl.Body, out, nil, nil)
						}
					}
				}
			}
		}
		return true
	})
}

func resolvedTenantRepoMethod(info *types.Info, call *ast.CallExpr) (string, bool) {
	sel, ok := call.Fun.(*ast.SelectorExpr)
	if !ok {
		return "", false
	}
	selection := info.Selections[sel]
	if selection == nil {
		return "", false
	}
	fn, ok := selection.Obj().(*types.Func)
	if !ok || fn.Pkg() == nil || fn.Pkg().Path() != tenantStorePath {
		return "", false
	}
	recv := selection.Recv()
	if ptr, ok := recv.(*types.Pointer); ok {
		recv = ptr.Elem()
	}
	named, ok := recv.(*types.Named)
	if !ok {
		return "", false
	}
	repoName := named.Obj().Name()
	switch repoName {
	case "CatalogRepo", "MeteringRepo", "ConnectionRepo":
		return repoName + "." + fn.Name(), true
	default:
		return "", false
	}
}

func findRuntimeRepoMethodConsumers(pkgs []*packages.Package) map[string]map[string]struct{} {
	consumers := make(map[string]map[string]struct{})
	for _, pkg := range pkgs {
		if pkg.PkgPath == apiStorePkgPath ||
			strings.HasPrefix(pkg.PkgPath, apiStorePkgPath+"/") ||
			pkg.PkgPath == cpModulePath+"/internal/e2e" ||
			pkg.PkgPath == cpModulePath+"/internal/aocli" {
			continue
		}
		for i, file := range pkg.Syntax {
			filePath := ""
			if i < len(pkg.CompiledGoFiles) {
				filePath = pkg.CompiledGoFiles[i]
			}
			base := filepath.Base(filePath)
			// Exclude pure CRUD route registration & CRUD service files so CRUD
			// plumbing never counts as a runtime consumer of its own tables.
			if pkg.PkgPath == apiHTTPPkgPath && (base == "catalog_routes.go" || base == "onboarding_routes.go") {
				continue
			}
			if pkg.PkgPath == apiServicePath && (base == "catalog_service.go" || base == "onboarding_service.go") {
				continue
			}
			ast.Inspect(file, func(n ast.Node) bool {
				call, ok := n.(*ast.CallExpr)
				if !ok {
					return true
				}
				if methodKey, ok := resolvedTenantRepoMethod(pkg.TypesInfo, call); ok {
					locs := consumers[methodKey]
					if locs == nil {
						locs = make(map[string]struct{})
						consumers[methodKey] = locs
					}
					locs[pkg.PkgPath+":"+base] = struct{}{}
				}
				return true
			})
		}
	}
	return consumers
}

// TestArch_PersistenceAndTransportBoundaries enforces PRODUCT.md Invariants #3,
// #4, and #8 using resolved Go types across all non-test control-plane packages:
//   - Only internal/api/store may open raw SQL/pgx pools.
//   - Tenant/system repos must never manage transactions and DBTX stays narrow.
//   - Core services (internal/api/service) and pre-HTTP admin/install commands
//     (internal/admin) must never import or reference net/http or api/http.
//   - ForgeSync must never wire deprecated static ForgeRepos or gate tenant
//     catalog polling on MultiTenant.
//   - cmd/ao-control must execute one always-multi-tenant code path: zero
//     MultiTenant/multiTenant/ForgeRepos fields or parameters, and every wired
//     config struct with a MultiTenant or RequireTenant bool field must set it
//     to constant true.
func TestArch_PersistenceAndTransportBoundaries(t *testing.T) {
	pkgs := loadControlPlanePackages(t)

	forbiddenSQLOpen := map[string]struct{}{
		"database/sql.Open":                             {},
		"database/sql.OpenDB":                           {},
		"github.com/jackc/pgx/v5/pgxpool.New":           {},
		"github.com/jackc/pgx/v5/pgxpool.NewWithConfig": {},
		"github.com/jackc/pgx/v5.Connect":               {},
		"github.com/jackc/pgx/v5.ConnectConfig":         {},
	}
	forbiddenTxMethods := map[string]struct{}{
		"Begin":    {},
		"BeginTx":  {},
		"Commit":   {},
		"Rollback": {},
	}
	expectedDBTXMethods := []string{"ExecContext", "QueryContext", "QueryRowContext"}

	var violations []string
	verifiedDBTX := make(map[string]bool)

	for _, pkg := range pkgs {
		isStorePkg := pkg.PkgPath == apiStorePkgPath
		isRepoPkg := pkg.PkgPath == tenantStorePath || pkg.PkgPath == systemStorePath
		isAOControlPkg := pkg.PkgPath == aoControlPkg
		isCoreServiceOrAdmin := pkg.PkgPath == apiServicePath ||
			strings.HasPrefix(pkg.PkgPath, apiServicePath+"/") ||
			pkg.PkgPath == adminPkgPath ||
			strings.HasPrefix(pkg.PkgPath, adminPkgPath+"/")

		// 1. Verify DBTX interface in both repo packages stays narrow (no tx methods).
		if isRepoPkg {
			obj := pkg.Types.Scope().Lookup("DBTX")
			if obj == nil {
				violations = append(violations, pkg.PkgPath+": missing DBTX interface")
			} else if iface, ok := obj.Type().Underlying().(*types.Interface); !ok {
				violations = append(violations, pkg.PkgPath+": DBTX is not an interface")
			} else {
				var got []string
				for m := range iface.Methods() {
					got = append(got, m.Name())
				}
				sort.Strings(got)
				if !slices.Equal(got, expectedDBTXMethods) {
					violations = append(violations, pkg.PkgPath+": DBTX methods drifted to "+strings.Join(got, ", ")+" (want "+strings.Join(expectedDBTXMethods, ", ")+")")
				}
				verifiedDBTX[pkg.PkgPath] = true
			}
		}

		// 2. Forbid net/http and api/http imports in core services and admin/install packages.
		if isCoreServiceOrAdmin {
			for impPath := range pkg.Imports {
				if impPath == "net/http" || strings.HasPrefix(impPath, "net/http/") || impPath == apiHTTPPkgPath {
					violations = append(violations, pkg.PkgPath+": forbidden transport import "+impPath)
				}
			}
			for id, obj := range pkg.TypesInfo.Uses {
				if obj == nil || obj.Pkg() == nil {
					continue
				}
				p := obj.Pkg().Path()
				if p == "net/http" || strings.HasPrefix(p, "net/http/") || p == apiHTTPPkgPath {
					pos := pkg.Fset.Position(id.Pos())
					violations = append(violations, pos.String()+": forbidden transport type/symbol reference "+p+"."+obj.Name())
				}
			}
		}

		// 2b. Enforce always-multi-tenant in cmd/ao-control: forbid any struct
		// field named MultiTenant/multiTenant/ForgeRepos.
		if isAOControlPkg {
			for _, name := range pkg.Types.Scope().Names() {
				obj := pkg.Types.Scope().Lookup(name)
				tn, ok := obj.(*types.TypeName)
				if !ok {
					continue
				}
				st, ok := tn.Type().Underlying().(*types.Struct)
				if !ok {
					continue
				}
				for f := range st.Fields() {
					switch f.Name() {
					case "MultiTenant", "multiTenant", "ForgeRepos":
						pos := pkg.Fset.Position(f.Pos())
						violations = append(violations, pos.String()+": always-multi-tenant violation: "+name+"."+f.Name()+" is forbidden in cmd/ao-control")
					}
				}
			}
		}

		for _, file := range pkg.Syntax {
			ast.Inspect(file, func(n ast.Node) bool {
				switch node := n.(type) {
				case *ast.CallExpr:
					// 3. Forbid opening raw SQL pools outside control-plane/internal/api/store.
					if !isStorePkg {
						if qual, ok := resolvedPackageFunc(pkg.TypesInfo, node); ok {
							if _, banned := forbiddenSQLOpen[qual]; banned {
								pos := pkg.Fset.Position(node.Pos())
								violations = append(violations, pos.String()+": forbidden SQL pool constructor "+qual+" outside internal/api/store")
							}
						}
					}

					// 4. Forbid Begin/BeginTx/Commit/Rollback on sql/pgx types inside repo packages.
					if isRepoPkg {
						if sel, ok := node.Fun.(*ast.SelectorExpr); ok {
							if selection := pkg.TypesInfo.Selections[sel]; selection != nil {
								if fn, ok := selection.Obj().(*types.Func); ok && fn.Pkg() != nil {
									p := fn.Pkg().Path()
									if (p == "database/sql" || p == "github.com/jackc/pgx/v5" || strings.HasPrefix(p, "github.com/jackc/pgx/v5/")) &&
										hasKey(forbiddenTxMethods, fn.Name()) {
										pos := pkg.Fset.Position(node.Pos())
										violations = append(violations, pos.String()+": repository must not manage transaction lifecycle ("+p+"."+fn.Name()+")")
									}
								}
							}
						}
					}

				case *ast.CompositeLit:
					// 5. Single-configuration-plane guard on ForgeSyncConfig.
					if named, ok := namedStructType(pkg.TypesInfo.TypeOf(node)); ok &&
						named.Obj().Pkg() != nil &&
						named.Obj().Pkg().Path() == apiHTTPPkgPath &&
						named.Obj().Name() == "ForgeSyncConfig" {
						for _, elt := range node.Elts {
							kv, ok := elt.(*ast.KeyValueExpr)
							if !ok {
								continue
							}
							keyIdent, ok := kv.Key.(*ast.Ident)
							if !ok {
								continue
							}
							if keyIdent.Name == "Repositories" && referencesFieldNamed(kv.Value, "ForgeRepos") {
								pos := pkg.Fset.Position(kv.Pos())
								violations = append(violations, pos.String()+": ForgeSyncConfig.Repositories must not be wired from deprecated ForgeRepos")
							}
							if keyIdent.Name == "UseTenantCatalog" && referencesFieldNamed(kv.Value, "MultiTenant") {
								pos := pkg.Fset.Position(kv.Pos())
								violations = append(violations, pos.String()+": ForgeSyncConfig.UseTenantCatalog must not be gated on MultiTenant")
							}
						}
					}

					// 5b. Always-multi-tenant guard in cmd/ao-control: any populated wired
					// config struct containing MultiTenant or RequireTenant bool fields
					// MUST set them explicitly to constant true.
					if isAOControlPkg && len(node.Elts) > 0 {
						if named, ok := namedStructType(pkg.TypesInfo.TypeOf(node)); ok {
							if st, ok := named.Underlying().(*types.Struct); ok {
								requiredTrue := make(map[string]bool)
								for f := range st.Fields() {
									if (f.Name() == "MultiTenant" || f.Name() == "RequireTenant") && isBoolType(f.Type()) {
										requiredTrue[f.Name()] = false
									}
								}
								if len(requiredTrue) > 0 {
									for _, elt := range node.Elts {
										kv, ok := elt.(*ast.KeyValueExpr)
										if !ok {
											continue
										}
										keyIdent, ok := kv.Key.(*ast.Ident)
										if !ok {
											continue
										}
										if _, tracked := requiredTrue[keyIdent.Name]; tracked {
											if evalBoolConstantTrue(pkg.TypesInfo, kv.Value) {
												requiredTrue[keyIdent.Name] = true
											} else {
												pos := pkg.Fset.Position(kv.Pos())
												violations = append(violations, pos.String()+": always-multi-tenant violation: "+named.Obj().Name()+"."+keyIdent.Name+" must be constant true")
												requiredTrue[keyIdent.Name] = true
											}
										}
									}
									for _, fieldName := range sortedKeys(requiredTrue) {
										if !requiredTrue[fieldName] {
											pos := pkg.Fset.Position(node.Pos())
											violations = append(violations, pos.String()+": always-multi-tenant violation: "+named.Obj().Name()+" omits "+fieldName+": true")
										}
									}
								}
							}
						}
					}

				case *ast.AssignStmt:
					// 5c. Any assignment to .MultiTenant / .RequireTenant in cmd/ao-control
					// must assign constant true.
					if isAOControlPkg && len(node.Lhs) == len(node.Rhs) {
						for i, lhs := range node.Lhs {
							sel, ok := lhs.(*ast.SelectorExpr)
							if !ok {
								continue
							}
							if sel.Sel.Name == "MultiTenant" || sel.Sel.Name == "RequireTenant" {
								if !evalBoolConstantTrue(pkg.TypesInfo, node.Rhs[i]) {
									pos := pkg.Fset.Position(node.Pos())
									violations = append(violations, pos.String()+": always-multi-tenant violation: assignment to ."+sel.Sel.Name+" must be constant true")
								}
							}
						}
					}

				case *ast.FuncDecl:
					// 6. ForgeSyncService.HasDynamicTargets must not gate on multiTenant.
					if pkg.PkgPath == apiHTTPPkgPath && node.Name.Name == "HasDynamicTargets" && node.Body != nil {
						if referencesFieldNamed(node.Body, "multiTenant") {
							pos := pkg.Fset.Position(node.Pos())
							violations = append(violations, pos.String()+": ForgeSyncService.HasDynamicTargets must not gate DB tenant catalog on multiTenant")
						}
					}
					// 6b. Forbid multiTenant/MultiTenant parameters in cmd/ao-control.
					if isAOControlPkg && node.Type != nil && node.Type.Params != nil {
						for _, field := range node.Type.Params.List {
							for _, ident := range field.Names {
								if ident.Name == "multiTenant" || ident.Name == "MultiTenant" {
									pos := pkg.Fset.Position(ident.Pos())
									violations = append(violations, pos.String()+": always-multi-tenant violation: parameter "+ident.Name+" is forbidden in cmd/ao-control")
								}
							}
						}
					}
				}
				return true
			})
		}
	}

	for _, required := range []string{tenantStorePath, systemStorePath} {
		if !verifiedDBTX[required] {
			violations = append(violations, "did not verify DBTX interface in "+required)
		}
	}

	if len(violations) > 0 {
		t.Fatalf("persistence/transport boundary violations:\n- %s", strings.Join(violations, "\n- "))
	}
}

// TestArch_HTTPRoutesAuthCoverage inspects every (*http.ServeMux).Handle and
// HandleFunc registration in control-plane/internal/api/http using go/types
// and fails closed if any route lacks auth middleware and is not in the
// CODEOWNERS-reviewed public/custom-auth allowlist (or if an allowlist entry
// becomes stale).
func TestArch_HTTPRoutesAuthCoverage(t *testing.T) {
	pkgs := loadControlPlanePackages(t)

	var httpPkg *packages.Package
	for _, p := range pkgs {
		if p.PkgPath == apiHTTPPkgPath {
			httpPkg = p
			break
		}
	}
	if httpPkg == nil {
		t.Fatalf("package %s not found", apiHTTPPkgPath)
	}

	seenAllowlisted := make(map[string]bool)
	totalRoutes := 0
	var violations []string

	for _, file := range httpPkg.Syntax {
		ast.Inspect(file, func(n ast.Node) bool {
			call, ok := n.(*ast.CallExpr)
			if !ok || !isServeMuxRegistration(httpPkg.TypesInfo, call) || len(call.Args) < 2 {
				return true
			}
			pattern, ok := evalStringConstant(httpPkg.TypesInfo, call.Args[0])
			if !ok {
				pos := httpPkg.Fset.Position(call.Pos())
				violations = append(violations, pos.String()+": mux route pattern must be a statically resolvable string constant")
				return true
			}
			totalRoutes++
			if exprHasAuthWrapper(httpPkg.TypesInfo, call.Args[1]) {
				return true
			}
			if _, allowed := explicitPublicOrCustomAuthRoutes[pattern]; allowed {
				seenAllowlisted[pattern] = true
				return true
			}
			pos := httpPkg.Fset.Position(call.Pos())
			violations = append(violations, pos.String()+": HTTP route "+pattern+" registered without Authenticator middleware and not in explicitPublicOrCustomAuthRoutes")
			return true
		})
	}

	if totalRoutes == 0 {
		t.Fatal("discovered 0 HTTP routes in control-plane/internal/api/http")
	}

	for _, pattern := range sortedKeys(explicitPublicOrCustomAuthRoutes) {
		if !seenAllowlisted[pattern] {
			violations = append(violations, "stale explicitPublicOrCustomAuthRoutes entry: "+pattern+" (route no longer registered unwrapped)")
		}
	}

	if len(violations) > 0 {
		t.Fatalf("HTTP route auth coverage audit failed:\n- %s", strings.Join(violations, "\n- "))
	}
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

func isServeMuxRegistration(info *types.Info, call *ast.CallExpr) bool {
	sel, ok := call.Fun.(*ast.SelectorExpr)
	if !ok {
		return false
	}
	selection := info.Selections[sel]
	if selection == nil {
		return false
	}
	fn, ok := selection.Obj().(*types.Func)
	if !ok || fn.Pkg() == nil || fn.Pkg().Path() != "net/http" {
		return false
	}
	if fn.Name() != "Handle" && fn.Name() != "HandleFunc" {
		return false
	}
	recv := selection.Recv()
	if ptr, ok := recv.(*types.Pointer); ok {
		recv = ptr.Elem()
	}
	named, ok := recv.(*types.Named)
	return ok && named.Obj().Name() == "ServeMux"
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

func extractReferencedHandlers(info *types.Info, expr ast.Expr) []*types.Func {
	var out []*types.Func
	ast.Inspect(expr, func(n ast.Node) bool {
		switch node := n.(type) {
		case *ast.SelectorExpr:
			if sel := info.Selections[node]; sel != nil {
				if fn, ok := sel.Obj().(*types.Func); ok && fn.Pkg() != nil && fn.Pkg().Path() == apiHTTPPkgPath {
					out = append(out, fn)
				}
			}
		case *ast.Ident:
			if fn, ok := info.Uses[node].(*types.Func); ok && fn.Pkg() != nil && fn.Pkg().Path() == apiHTTPPkgPath {
				out = append(out, fn)
			}
		}
		return true
	})
	return out
}

func exprHasAuthWrapper(info *types.Info, expr ast.Expr) bool {
	authMethods := map[string]struct{}{
		"Protect":              {},
		"RequireOperator":      {},
		"RequirePlanner":       {},
		"RequireApprover":      {},
		"RequireAuthenticated": {},
		"Authenticate":         {},
		"RequireOrigin":        {},
	}
	localWrappers := map[string]struct{}{
		"protect":         {},
		"requireRead":     {},
		"requireMutation": {},
		"wsPost":          {},
	}
	found := false
	ast.Inspect(expr, func(n ast.Node) bool {
		if found {
			return false
		}
		// Never descend into inline func literals — auth must wrap the route
		// handler itself, not appear inside one branch of a closure.
		if _, isFuncLit := n.(*ast.FuncLit); isFuncLit {
			return false
		}
		switch node := n.(type) {
		case *ast.SelectorExpr:
			if sel := info.Selections[node]; sel != nil {
				if fn, ok := sel.Obj().(*types.Func); ok && fn.Pkg() != nil && fn.Pkg().Path() == apiHTTPPkgPath {
					recv := sel.Recv()
					if ptr, ok := recv.(*types.Pointer); ok {
						recv = ptr.Elem()
					}
					if named, ok := recv.(*types.Named); ok && named.Obj().Name() == "Authenticator" {
						if _, ok := authMethods[fn.Name()]; ok {
							found = true
							return false
						}
					}
				}
			}
		case *ast.Ident:
			if _, ok := localWrappers[node.Name]; ok {
				found = true
				return false
			}
		}
		return true
	})
	return found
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

func namedStructType(t types.Type) (*types.Named, bool) {
	if t == nil {
		return nil, false
	}
	if ptr, ok := t.(*types.Pointer); ok {
		t = ptr.Elem()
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
