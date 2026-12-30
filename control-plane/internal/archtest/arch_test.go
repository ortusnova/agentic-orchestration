package archtest_test

import (
	"go/ast"
	"go/token"
	"go/types"
	"maps"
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
// resource exposed via /api/v1/* now has a live non-CRUD runtime consumer.
// Any newly added dead-end resource fails closed immediately.
var trackedWriteToEffectGaps = map[string]string{}

// appendOnlyLedgerResources lists Control API resources backed by append-only
// runtime-written ledgers (e.g. metering usage records written by egress
// metering and queried via reporting APIs), where a live non-CRUD runtime
// writer proves dataplane wiring. Every other persisted resource MUST have a
// live non-CRUD runtime READ/enforcement consumer.
var appendOnlyLedgerResources = map[string]bool{
	"usage": true,
}

// explicitPublicOrCustomAuthRoutes is the CODEOWNERS-reviewed allowlist of
// HTTP routes in control-plane/internal/api/http that intentionally do not use
// a blocking *Authenticator middleware at mux registration time because they
// are public auth discovery/login/logout endpoints, fail-closed 405/503 stubs,
// or perform route-specific cryptographic/token verification internally.
var explicitPublicOrCustomAuthRoutes = map[string]string{
	"GET /api/auth/mode":                     "public auth mode discovery",
	"GET /api/about":                         "public version/about metadata",
	"GET /api/auth/login":                    "public OIDC login initiation",
	"GET /api/auth/callback":                 "public OIDC authorization code callback",
	"POST /api/login":                        "public password login endpoint (RequireOrigin CSRF enforced)",
	"POST /api/logout":                       "public session logout endpoint (RequireOrigin CSRF enforced)",
	"POST /api/v1/webhooks/forge":            "fail-closed HMAC webhook signature verification in ForgeSyncService",
	"POST /api/v1/webhooks/{forge}":          "fail-closed HMAC webhook signature verification in ForgeSyncService",
	"GET /api/v1/planning-store/snapshot":    "worker/operator auth verified inside handlePlanningStoreSnapshot",
	"POST /api/v1/planning-store/hygiene-pr": "non-browser internal steward bearer token and tenant repo ownership verified inside handlePlanningStoreHygienePR",
	"POST /api/v1/sessions/{id}/commands":    "dual human CSRF+RBAC and worker session-token verification in handler",
	"POST /api/v1/sessions/{id}/escalate":    "dual human CSRF+RBAC and worker session-token verification in handler",
	"POST /api/v1/sessions/{id}/broker":      "dual human CSRF+RBAC and acp-broker session-token verification in handler",
	"POST /mcp/remote":                       "custom JSON-RPC principal + CSRF verification in handleRemotePost",
	"GET /mcp/remote":                        "405 method-not-allowed stub for GET /mcp/remote",
	"POST /mcp/workstream":                   "worker identity / JSON-RPC principal + CSRF verification in RegisterMCPRoutes",
	"GET /mcp/workstream":                    "405 method-not-allowed stub for GET /mcp/workstream",
	"POST /api/v1/telemetry/otlp/v1/traces":  "control-token / attempt-grant / Authenticator verification in OTLP relay",
	"POST /api/v1/telemetry/otlp/v1/metrics": "control-token / attempt-grant / Authenticator verification in OTLP relay",
	"POST /api/v1/telemetry/otlp/v1/logs":    "control-token / attempt-grant / Authenticator verification in OTLP relay",
}

// explicitSkipTenantContextRoutes is the CODEOWNERS-reviewed allowlist of
// authenticated TypedRouter.HandleTenant routes that intentionally set
// SkipTenantContext: true for cross-tenant/bootstrap discovery.
var explicitSkipTenantContextRoutes = map[string]string{
	"GET /api/me":         "authenticated principal discovery and accessible-tenant listing",
	"GET /api/v1/tenants": "authenticated cross-tenant listing of accessible tenants",
}

// explicitNonCookieCSRFRoutes lists mutating routes in api/http that never
// accept browser session cookies (e.g. inbound forge HMAC webhooks).
var explicitNonCookieCSRFRoutes = map[string]string{
	"POST /api/v1/webhooks/forge":            "non-browser inbound forge HMAC webhook",
	"POST /api/v1/webhooks/{forge}":          "non-browser inbound forge HMAC webhook",
	"POST /api/v1/planning-store/hygiene-pr": "non-browser internal steward bearer token only (cookies never accepted)",
}

// explicitInternalCSRFRoutes lists mutating routes in api/http that intentionally
// perform CSRF origin verification inside their handler (for example dual
// human-cookie + worker-bearer routes). The audit mechanically verifies via
// go/types + AST that each handler transitively invokes RequireOrigin,
// RequireCSRF, or checkOrigin.
var explicitInternalCSRFRoutes = map[string]string{
	"POST /api/v1/sessions/{id}/commands":    "dual-auth handler invokes auth.RequireOrigin for human callers",
	"POST /api/v1/sessions/{id}/escalate":    "dual-auth handler invokes auth.RequireOrigin for human callers",
	"POST /api/v1/sessions/{id}/broker":      "dual-auth handler invokes auth.RequireOrigin for human callers",
	"POST /mcp/remote":                       "JSON-RPC handler invokes auth.checkOrigin for browser/cookie callers",
	"POST /mcp/workstream":                   "dual worker/human handler invokes auth.checkOrigin for human callers",
	"POST /api/v1/telemetry/otlp/v1/traces":  "dual control/grant/human handler invokes auth.checkOrigin for browser/cookie callers",
	"POST /api/v1/telemetry/otlp/v1/metrics": "dual control/grant/human handler invokes auth.checkOrigin for browser/cookie callers",
	"POST /api/v1/telemetry/otlp/v1/logs":    "dual control/grant/human handler invokes auth.checkOrigin for browser/cookie callers",
}

// trackedCSRFGaps is a fail-closed burn-down ratchet of mutating cookie-capable
// routes in api/http currently missing CSRF origin checks. Adding any new gap
// fails immediately, and fixing any tracked route without removing it from this
// map fails immediately so Phase 1 tightens it monotonically to 0.
var trackedCSRFGaps = map[string]string{}

// explicitNonAPIHTTPRoutes is the strict fail-closed exact allowlist of every
// (*http.ServeMux).Handle / HandleFunc registration across all control-plane
// packages outside internal/api/http. Adding any unreviewed route anywhere in
// control-plane fails immediately, and removing a route requires removing its
// entry here.
var explicitNonAPIHTTPRoutes = map[string]string{
	"cmd/ao-control:GET /healthz":                                        "public liveness probe",
	"cmd/ao-control:GET /readyz":                                         "public DB readiness probe",
	"cmd/ao-control:GET /api/v1/internal/provider-routes":                "constant-time control-token auth inside handler",
	"cmd/ao-control:/v1/events/intake":                                   "EventIntakeHandler enforces auth/signature verification inside ServeHTTP",
	"cmd/ao-control:wsSpawnMCP.RoutePath()":                              "workstream MCPServer enforces worker/control auth inside ServeHTTP",
	`cmd/ao-control:prefix + "/"`:                                        "romcp.Router enforces bearer/tenant auth inside ServeHTTP",
	"cmd/ao-control:/":                                                   "public embedded web_ui SPA static assets",
	"internal/aocli:/callback":                                           "ephemeral localhost OIDC loopback callback server in ao CLI",
	"internal/aocli:GET /healthz":                                        "localhost-only CLI telemetry proxy health probe",
	"internal/aocli:POST /v1/traces":                                     "localhost-only CLI OTLP relay forwarding with operator token",
	"internal/aocli:POST /v1/metrics":                                    "localhost-only CLI OTLP relay forwarding with operator token",
	"internal/aocli:POST /v1/logs":                                       "localhost-only CLI OTLP relay forwarding with operator token",
	"internal/bundles:GET /v1/workstreams/{ws}/sessions":                 "wrapped in h.withTenantAuth",
	"internal/bundles:GET /v1/workstreams/{ws}/sessions/{sess}":          "wrapped in h.withTenantAuth",
	"internal/bundles:PUT /v1/workstreams/{ws}/sessions/{sess}/metadata": "wrapped in h.withTenantAuth",
	"internal/bundles:POST /v1/workstreams/{ws}/sessions/{sess}/events":  "wrapped in h.withTenantAuth",
	"internal/bundles:POST /v1/snapshots":                                "wrapped in h.withTenantAuth",
	"internal/bundles:GET /v1/snapshots/{ws}/{sess}/{snap}":              "wrapped in h.withTenantAuth",
	"internal/bundles:/api/v1/bundles/":                                  "bundles.Handler enforces token/tenant auth in ServeHTTP",
	"internal/bundles:/api/v1/checkpoints/":                              "bundles.Handler enforces token/tenant auth in ServeHTTP",
	"internal/cirehearsal:/api/v1/ci/rehearse":                           "wrapped in p.AuthMiddleware",
	"internal/dispatcher:/api/v1/dispatcher/tick":                        "wrapped in h.AuthMiddleware",
	"internal/dispatcher:/api/v1/dispatcher/stories/":                    "wrapped in h.AuthMiddleware",
	"internal/filespolicy:/api/v1/sessions/validate-bindings":            "filespolicy.HTTPHandler enforces h.authenticate fail-closed",
	"internal/filespolicy:/api/v1/sessions/capability-grants":            "filespolicy.HTTPHandler enforces h.authenticate fail-closed",
	"internal/tokens:/api/v1/tokens/mint":                                "wrapped in s.MintAuthMiddleware",
	"internal/tokens:/api/v1/tokens/revoke":                              "wrapped in s.AuthMiddleware",
	"internal/tokens:/api/v1/tokens/introspect":                          "wrapped in s.AuthMiddleware",
	"internal/tokens:/api/v1/tokens/forge-token":                         "wrapped in s.AuthMiddleware",
}

// trackedAOControlZeroValueMultiTenantVars is burned down to empty (0 entries):
// all MultiTenant / RequireTenant config fields have been deleted globally.
var trackedAOControlZeroValueMultiTenantVars = map[string]string{}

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
// using full Go type resolution across ALL *Repo types in store/tenant and ALL
// mutating /api/v1/* Control API routes:
//   - Follows multi-hop calls transitively within api/http and api/service
//     (including interface implementations, guarded by a visited set).
//   - Excludes CRUD route handlers and pure CRUD service methods structurally
//     rather than by hardcoded filenames.
//   - Distinguishes runtime read/enforcement consumers from write-only callers
//     so every persisted control/catalog/policy/routing/quota resource must
//     have a live runtime reader/enforcer outside CRUD.
func TestArch_WriteToEffectNoDeadEndCatalogResources(t *testing.T) {
	pkgs := loadControlPlanePackages(t)

	var httpPkg, svcPkg, tenantPkg *packages.Package
	for _, p := range pkgs {
		switch p.PkgPath {
		case apiHTTPPkgPath:
			httpPkg = p
		case apiServicePath:
			svcPkg = p
		case tenantStorePath:
			tenantPkg = p
		}
	}
	if httpPkg == nil {
		t.Fatalf("package %s not found", apiHTTPPkgPath)
	}
	if tenantPkg == nil {
		t.Fatalf("package %s not found", tenantStorePath)
	}

	knownRepoMethods := indexTenantRepoMethods(tenantPkg)
	if len(knownRepoMethods) == 0 {
		t.Fatal("discovered 0 exported *Repo methods in store/tenant")
	}

	discovered, violations := runWriteToEffectAudit(pkgs, httpPkg, svcPkg, tenantPkg, knownRepoMethods, trackedWriteToEffectGaps)
	if len(discovered) == 0 {
		t.Fatal("discovered 0 write-capable /api/v1/* tenant resources in api/http; route discovery failed")
	}

	// Verify core catalog, metering, flow, and persisted tenant API resources
	// are all discovered dynamically across /api/v1/* and all *Repo types.
	for _, required := range []string{
		"auth",
		"flows",
		"inbox",
		"onboarding",
		"projects",
		"provider_routes",
		"quotas",
		"remote_tasks",
		"repositories",
		"sessions",
		"stories",
		"usage",
		"workclasses",
	} {
		if _, ok := discovered[required]; !ok {
			t.Fatalf("expected /api/v1 resource %q to be discovered (got %v)", required, sortedKeys(discovered))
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

	t.Run("DMLReturningClassifiedAsWrite", func(t *testing.T) {
		for _, wantWrite := range []string{
			"ApprovalRepo.InsertApprovalAudit",
			"SessionRepo.AppendSessionEvent",
			"ApprovalRepo.ResolveGate",
		} {
			info, ok := knownRepoMethods[wantWrite]
			if !ok {
				t.Fatalf("expected tenant repo method %s to be discovered", wantWrite)
			}
			if !info.isWrite {
				t.Errorf("%s uses QueryRowContext INSERT...RETURNING and MUST be classified as isWrite=true", wantWrite)
			}
		}
		for _, wantRead := range []string{
			"CatalogRepo.ListProviderRoutes",
			"CatalogRepo.GetFlow",
			"ApprovalRepo.ListApprovalAudit",
			"SessionRepo.ListSessionEvents",
		} {
			info, ok := knownRepoMethods[wantRead]
			if !ok {
				t.Fatalf("expected tenant repo method %s to be discovered", wantRead)
			}
			if info.isWrite {
				t.Errorf("%s is a pure SELECT query and MUST be classified as isWrite=false", wantRead)
			}
		}
	})
}

func runWriteToEffectAudit(
	pkgs []*packages.Package,
	httpPkg, svcPkg, tenantPkg *packages.Package,
	knownRepoMethods map[string]repoMethodInfo,
	trackedGaps map[string]string,
) (map[string]*discoveredAPIResource, []string) {
	traversalPkgs := []*packages.Package{httpPkg}
	if svcPkg != nil {
		traversalPkgs = append(traversalPkgs, svcPkg)
	}
	allDecls := make(map[*types.Func]*ast.FuncDecl)
	pkgByPath := make(map[string]*packages.Package)
	for _, p := range traversalPkgs {
		pkgByPath[p.PkgPath] = p
		maps.Copy(allDecls, indexFuncDecls(p))
	}
	ifaceImpls := buildInterfaceMethodImpls(pkgs, traversalPkgs)

	routeRegistrars := detectRouteRegistrars(httpPkg)
	discovered, nonCRUDRouteHandlers := discoverAPIv1WriteResources(httpPkg, tenantPkg.PkgPath, pkgByPath, allDecls, ifaceImpls, knownRepoMethods)

	consumersByMethod := findRuntimeRepoMethodConsumers(
		pkgs, httpPkg, svcPkg, tenantPkg,
		pkgByPath, allDecls, ifaceImpls, knownRepoMethods,
		routeRegistrars, discovered, nonCRUDRouteHandlers,
	)

	var violations []string
	for _, resource := range sortedKeys(discovered) {
		res := discovered[resource]
		if len(res.methods) == 0 {
			violations = append(violations, "resource "+resource+" has no discovered repository method calls")
			continue
		}

		// Determine every *Repo type mutated by this resource's routes so a
		// dead-end resource cannot piggyback on a read-only validation call
		// against another repo (e.g. CatalogRepo.GetWorkClass).
		mutatedRepos := make(map[string]bool)
		for m := range res.methods {
			if info, ok := knownRepoMethods[m]; ok && info.isWrite {
				mutatedRepos[info.repo] = true
			}
		}

		var missingRepos []string
		var anyEffectiveConsumers []string
		for _, repoName := range sortedKeys(mutatedRepos) {
			readConsumerSet := make(map[string]struct{})
			writeConsumerSet := make(map[string]struct{})

			// Collect methods on repoName called by this resource.
			hasReadMethodInResource := false
			for m := range res.methods {
				info := knownRepoMethods[m]
				if info.repo != repoName {
					continue
				}
				if !info.isWrite {
					hasReadMethodInResource = true
				}
				for loc := range consumersByMethod[m] {
					if res.crudHandlerLocs[loc] {
						continue
					}
					if info.isWrite {
						writeConsumerSet[loc] = struct{}{}
					} else {
						readConsumerSet[loc] = struct{}{}
					}
				}
			}
			// If a resource only calls write methods on repoName (e.g.
			// POST /api/v1/sessions/{id}/escalate -> ExecutionRepo.CreateAttentionItem
			// without its own GET attention_items route), check if ANY read
			// method on repoName has a live non-CRUD runtime consumer.
			if !hasReadMethodInResource && len(readConsumerSet) == 0 {
				for m, info := range knownRepoMethods {
					if info.repo != repoName || info.isWrite {
						continue
					}
					for loc := range consumersByMethod[m] {
						if !res.crudHandlerLocs[loc] {
							readConsumerSet[loc] = struct{}{}
						}
					}
				}
			}

			effectiveSet := readConsumerSet
			if appendOnlyLedgerResources[resource] {
				merged := make(map[string]struct{}, len(readConsumerSet)+len(writeConsumerSet))
				maps.Copy(merged, readConsumerSet)
				maps.Copy(merged, writeConsumerSet)
				effectiveSet = merged
			}
			if len(effectiveSet) == 0 {
				detail := repoName + " (ZERO non-CRUD runtime read/enforcement consumers)"
				if len(writeConsumerSet) > 0 && !appendOnlyLedgerResources[resource] {
					detail = repoName + " (ONLY write-only runtime callers: " + strings.Join(sortedKeys(writeConsumerSet), ", ") + ")"
				}
				missingRepos = append(missingRepos, detail)
			} else {
				anyEffectiveConsumers = append(anyEffectiveConsumers, sortedKeys(effectiveSet)...)
			}
		}

		_, isTrackedGap := trackedGaps[resource]
		switch {
		case len(missingRepos) > 0 && !isTrackedGap:
			violations = append(violations,
				"dead-end Control API resource "+resource+" calls "+strings.Join(sortedKeys(res.methods), ", ")+
					" in CRUD handlers but lacks live runtime consumer for mutated repo(s): "+strings.Join(missingRepos, "; "))
		case len(missingRepos) == 0 && len(anyEffectiveConsumers) > 0 && isTrackedGap:
			violations = append(violations,
				"stale trackedWriteToEffectGaps entry "+resource+": live runtime consumers now exist ("+
					strings.Join(anyEffectiveConsumers, ", ")+"); remove it from trackedWriteToEffectGaps and .ael/system.k")
		}
	}

	for gap := range trackedGaps {
		if _, ok := discovered[gap]; !ok {
			violations = append(violations, "orphan trackedWriteToEffectGaps entry "+gap+" does not match any Control API resource")
		}
	}

	return discovered, violations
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

type discoveredAPIResource struct {
	hasMutatingRoute bool
	methods          map[string]struct{}
	crudHandlers     map[*types.Func]bool
	crudHandlerLocs  map[string]bool
}

// detectRouteRegistrars discovers ALL route registration functions in httpPkg,
// including both direct ServeMux callers (e.g. RegisterCatalogRoutes,
// router.RegisterRoutes) and transitive wrapper registrars (e.g.
// RegisterInteractiveSessionRoutes, RegisterProviderAuthRoutes,
// Authenticator.RegisterAuthRoutes).
func detectRouteRegistrars(httpPkg *packages.Package) map[*types.Func]bool {
	registrars := make(map[*types.Func]bool)
	for _, file := range httpPkg.Syntax {
		for _, decl := range file.Decls {
			fd, ok := decl.(*ast.FuncDecl)
			if !ok || fd.Body == nil {
				continue
			}
			hasMuxReg := false
			ast.Inspect(fd.Body, func(n ast.Node) bool {
				if hasMuxReg {
					return false
				}
				if call, ok := n.(*ast.CallExpr); ok {
					if isServeMuxRegistration(httpPkg.TypesInfo, call) {
						hasMuxReg = true
						return false
					}
					if _, isTyped := resolveTypedRouterCall(httpPkg.TypesInfo, call); isTyped {
						hasMuxReg = true
						return false
					}
				}
				return true
			})
			if hasMuxReg {
				if fn, ok := httpPkg.TypesInfo.Defs[fd.Name].(*types.Func); ok {
					registrars[fn] = true
				}
			}
		}
	}

	// Fixed-point expand: any function in httpPkg calling a route registrar is
	// itself a route registrar (e.g. RegisterInteractiveSessionRoutes ->
	// rt.RegisterRoutes).
	for {
		changed := false
		for _, file := range httpPkg.Syntax {
			for _, decl := range file.Decls {
				fd, ok := decl.(*ast.FuncDecl)
				if !ok || fd.Body == nil {
					continue
				}
				fn, ok := httpPkg.TypesInfo.Defs[fd.Name].(*types.Func)
				if !ok || registrars[fn] {
					continue
				}
				callsRegistrar := false
				ast.Inspect(fd.Body, func(n ast.Node) bool {
					if callsRegistrar {
						return false
					}
					switch node := n.(type) {
					case *ast.SelectorExpr:
						if sel := httpPkg.TypesInfo.Selections[node]; sel != nil {
							if callee, ok := sel.Obj().(*types.Func); ok && registrars[callee] {
								callsRegistrar = true
								return false
							}
						}
					case *ast.Ident:
						if callee, ok := httpPkg.TypesInfo.Uses[node].(*types.Func); ok && registrars[callee] {
							callsRegistrar = true
							return false
						}
					}
					return true
				})
				if callsRegistrar {
					registrars[fn] = true
					changed = true
				}
			}
		}
		if !changed {
			break
		}
	}
	return registrars
}

func discoverAPIv1WriteResources(
	httpPkg *packages.Package,
	tenantPkgPath string,
	pkgByPath map[string]*packages.Package,
	allDecls map[*types.Func]*ast.FuncDecl,
	ifaceImpls map[*types.Func][]*types.Func,
	knownRepoMethods map[string]repoMethodInfo,
) (map[string]*discoveredAPIResource, map[*types.Func]bool) {
	allResources := make(map[string]*discoveredAPIResource)
	allRouteHandlers := make(map[*types.Func]bool)
	httpPkgPath := httpPkg.PkgPath

	for i, file := range httpPkg.Syntax {
		base := ""
		if i < len(httpPkg.CompiledGoFiles) {
			base = filepath.Base(httpPkg.CompiledGoFiles[i])
		}
		ast.Inspect(file, func(n ast.Node) bool {
			call, ok := n.(*ast.CallExpr)
			if !ok {
				return true
			}
			var patternExpr, handlerExpr ast.Expr
			if tr, isTyped := resolveTypedRouterCall(httpPkg.TypesInfo, call); isTyped {
				patternExpr = tr.patternExpr
				handlerExpr = tr.handlerExpr
			} else if sm, isMux := resolveServeMuxCall(httpPkg.TypesInfo, call); isMux {
				patternExpr = sm.patternExpr
				handlerExpr = sm.handlerExpr
			} else {
				return true
			}
			pattern, ok := evalStringConstant(httpPkg.TypesInfo, patternExpr)
			if !ok {
				return true
			}
			handlers := extractReferencedPkgFuncs(httpPkg.TypesInfo, httpPkgPath, handlerExpr)
			for _, fn := range handlers {
				allRouteHandlers[fn] = true
			}
			resource, tracked := classifyAPIv1Resource(pattern)
			if !tracked {
				return true
			}
			res := allResources[resource]
			if res == nil {
				res = &discoveredAPIResource{
					methods:         make(map[string]struct{}),
					crudHandlers:    make(map[*types.Func]bool),
					crudHandlerLocs: make(map[string]bool),
				}
				allResources[resource] = res
			}
			if isMutatingHTTPPattern(pattern) {
				res.hasMutatingRoute = true
			}

			// Collect handlers directly referenced in route registration
			// and walk transitively across api/http and api/service (multi-hop +
			// interface implementations) with a visited set.
			visited := make(map[*types.Func]bool)
			for _, fn := range handlers {
				res.crudHandlers[fn] = true
				res.crudHandlerLocs[httpPkgPath+":"+funcLocationTag(httpPkg, fn)] = true
				collectTenantRepoMethodsTransitive(fn, tenantPkgPath, pkgByPath, allDecls, ifaceImpls, knownRepoMethods, visited, res.methods)
			}
			// Also inspect inline func literals directly inside the route registration.
			collectTenantRepoMethodsInNode(httpPkg.TypesInfo, handlerExpr, tenantPkgPath, pkgByPath, allDecls, ifaceImpls, knownRepoMethods, visited, res.methods)
			if base != "" {
				res.crudHandlerLocs[httpPkgPath+":"+base+":<inline>"] = true
			}
			return true
		})
	}

	// Keep only /api/v1/* resources that have at least one mutating route AND
	// actually mutate a persisted tenant *Repo (ignoring read-only views and
	// non-tenant-store endpoints like /api/v1/tenants or /api/v1/telemetry/*).
	out := make(map[string]*discoveredAPIResource)
	crudHandlers := make(map[*types.Func]bool)
	for name, res := range allResources {
		hasWriteMethod := false
		for m := range res.methods {
			if info, ok := knownRepoMethods[m]; ok && info.isWrite {
				hasWriteMethod = true
				break
			}
		}
		if res.hasMutatingRoute && hasWriteMethod {
			out[name] = res
			for fn := range res.crudHandlers {
				crudHandlers[fn] = true
			}
		}
	}

	nonCRUDRouteHandlers := make(map[*types.Func]bool)
	for fn := range allRouteHandlers {
		if !crudHandlers[fn] {
			nonCRUDRouteHandlers[fn] = true
		}
	}
	return out, nonCRUDRouteHandlers
}

func classifyAPIv1Resource(pattern string) (string, bool) {
	fields := strings.Fields(pattern)
	path := pattern
	if len(fields) >= 2 {
		path = fields[1]
	}
	if !strings.HasPrefix(path, "/api/v1/") {
		return "", false
	}
	rest := strings.Trim(strings.TrimPrefix(path, "/api/v1/"), "/")
	if rest == "" {
		return "", false
	}
	seg, sub, hasSub := strings.Cut(rest, "/")
	if seg == "" || strings.HasPrefix(seg, "{") {
		return "", false
	}
	if (seg == "catalog" || seg == "metering") && hasSub {
		subSeg, _, _ := strings.Cut(sub, "/")
		if subSeg == "" || strings.HasPrefix(subSeg, "{") {
			return "", false
		}
		return strings.ReplaceAll(subSeg, "-", "_"), true
	}
	return strings.ReplaceAll(seg, "-", "_"), true
}

func extractReferencedPkgFuncs(info *types.Info, targetPkgPath string, expr ast.Expr) []*types.Func {
	var out []*types.Func
	ast.Inspect(expr, func(n ast.Node) bool {
		switch node := n.(type) {
		case *ast.SelectorExpr:
			if sel := info.Selections[node]; sel != nil {
				if fn, ok := sel.Obj().(*types.Func); ok && fn.Pkg() != nil && fn.Pkg().Path() == targetPkgPath {
					if _, isAuth := authenticatorMethodName(info, node); isAuth {
						return true
					}
					out = append(out, fn)
				}
			}
		case *ast.Ident:
			if fn, ok := info.Uses[node].(*types.Func); ok && fn.Pkg() != nil && fn.Pkg().Path() == targetPkgPath {
				out = append(out, fn)
			}
		}
		return true
	})
	return out
}

func collectTenantRepoMethodsTransitive(
	fn *types.Func,
	tenantPkgPath string,
	pkgByPath map[string]*packages.Package,
	allDecls map[*types.Func]*ast.FuncDecl,
	ifaceImpls map[*types.Func][]*types.Func,
	knownRepoMethods map[string]repoMethodInfo,
	visited map[*types.Func]bool,
	out map[string]struct{},
) {
	if fn == nil || visited[fn] {
		return
	}
	visited[fn] = true
	decl := allDecls[fn]
	if decl == nil || decl.Body == nil || fn.Pkg() == nil {
		return
	}
	pkg := pkgByPath[fn.Pkg().Path()]
	if pkg == nil {
		return
	}
	collectTenantRepoMethodsInNode(pkg.TypesInfo, decl.Body, tenantPkgPath, pkgByPath, allDecls, ifaceImpls, knownRepoMethods, visited, out)
}

func collectTenantRepoMethodsInNode(
	info *types.Info,
	root ast.Node,
	tenantPkgPath string,
	pkgByPath map[string]*packages.Package,
	allDecls map[*types.Func]*ast.FuncDecl,
	ifaceImpls map[*types.Func][]*types.Func,
	knownRepoMethods map[string]repoMethodInfo,
	visited map[*types.Func]bool,
	out map[string]struct{},
) {
	if info == nil || root == nil {
		return
	}
	ast.Inspect(root, func(n ast.Node) bool {
		switch node := n.(type) {
		case *ast.CallExpr:
			if key, ok := resolvedTenantRepoMethod(info, node, tenantPkgPath, knownRepoMethods); ok {
				out[key] = struct{}{}
				return true
			}
		case *ast.SelectorExpr:
			// Handles both direct method calls and method values (e.g. wcResolver.ResolveCatalog).
			if sel := info.Selections[node]; sel != nil {
				if callee, ok := sel.Obj().(*types.Func); ok {
					followCalleeFunc(callee, tenantPkgPath, pkgByPath, allDecls, ifaceImpls, knownRepoMethods, visited, out)
				}
			} else if callee, ok := info.Uses[node.Sel].(*types.Func); ok {
				followCalleeFunc(callee, tenantPkgPath, pkgByPath, allDecls, ifaceImpls, knownRepoMethods, visited, out)
			}
		case *ast.Ident:
			if callee, ok := info.Uses[node].(*types.Func); ok {
				followCalleeFunc(callee, tenantPkgPath, pkgByPath, allDecls, ifaceImpls, knownRepoMethods, visited, out)
			}
		}
		return true
	})
}

func followCalleeFunc(
	callee *types.Func,
	tenantPkgPath string,
	pkgByPath map[string]*packages.Package,
	allDecls map[*types.Func]*ast.FuncDecl,
	ifaceImpls map[*types.Func][]*types.Func,
	knownRepoMethods map[string]repoMethodInfo,
	visited map[*types.Func]bool,
	out map[string]struct{},
) {
	if callee == nil || callee.Pkg() == nil {
		return
	}
	if _, inTarget := pkgByPath[callee.Pkg().Path()]; inTarget {
		collectTenantRepoMethodsTransitive(callee, tenantPkgPath, pkgByPath, allDecls, ifaceImpls, knownRepoMethods, visited, out)
	}
	if impls := ifaceImpls[callee]; len(impls) > 0 {
		for _, implFn := range impls {
			collectTenantRepoMethodsTransitive(implFn, tenantPkgPath, pkgByPath, allDecls, ifaceImpls, knownRepoMethods, visited, out)
		}
	}
}

func funcLocationTag(pkg *packages.Package, fn *types.Func) string {
	pos := pkg.Fset.Position(fn.Pos())
	return filepath.Base(pos.Filename) + ":" + fn.Name()
}

// findRuntimeRepoMethodConsumers discovers live non-CRUD runtime consumers of
// tenant repo methods across all control-plane packages:
//   - Route registrars (including transitive wrapper registrars like
//     RegisterInteractiveSessionRoutes / RegisterProviderAuthRoutes) and ALL
//     CRUD route handlers are pre-seeded in a blocked set so walking
//     cmd/ao-control NEVER descends through route registration into CRUD
//     handlers or 2nd-hop CRUD helpers.
//   - api/service methods are NOT standalone roots (pure CRUD services only
//     count when called from a live non-CRUD runtime caller).
//   - Inside api/http itself, ONLY verified non-CRUD entrypoints (non-CRUD
//     read-only routes like GET /api/v1/models or GET /api/v1/deliveries, plus
//     background/runtime methods reachable from non-CRUD packages) are walked,
//     and any 2nd/N-th-hop helper whose callers are exclusively CRUD handlers
//     never counts as a runtime consumer.
func findRuntimeRepoMethodConsumers(
	pkgs []*packages.Package,
	httpPkg, svcPkg, tenantPkg *packages.Package,
	pkgByPath map[string]*packages.Package,
	allDecls map[*types.Func]*ast.FuncDecl,
	ifaceImpls map[*types.Func][]*types.Func,
	knownRepoMethods map[string]repoMethodInfo,
	routeRegistrars map[*types.Func]bool,
	discovered map[string]*discoveredAPIResource,
	nonCRUDRouteHandlers map[*types.Func]bool,
) map[string]map[string]struct{} {
	consumers := make(map[string]map[string]struct{})
	addConsumer := func(methodKey, loc string) {
		locs := consumers[methodKey]
		if locs == nil {
			locs = make(map[string]struct{})
			consumers[methodKey] = locs
		}
		locs[loc] = struct{}{}
	}

	// Build the blocked set: every route registrar + every CRUD handler across
	// all discovered write-capable /api/v1/* resources.
	blocked := make(map[*types.Func]bool, len(routeRegistrars))
	maps.Copy(blocked, routeRegistrars)
	for _, res := range discovered {
		for fn := range res.crudHandlers {
			blocked[fn] = true
		}
	}

	newSeededVisited := func() map[*types.Func]bool {
		v := make(map[*types.Func]bool, len(blocked))
		maps.Copy(v, blocked)
		return v
	}

	tenantPkgPath := tenantPkg.PkgPath
	httpPkgPath := httpPkg.PkgPath
	svcPkgPath := ""
	if svcPkg != nil {
		svcPkgPath = svcPkg.PkgPath
	}

	// 1. Walk non-CRUD runtime packages (cmd/ao-control, egress, acpgateway,
	// workstream, dispatcher, cirehearsal, romcp, bundles, tokens, etc.),
	// blocking descent into all route registrars and CRUD handlers.
	for _, pkg := range pkgs {
		if pkg.PkgPath == apiStorePkgPath ||
			strings.HasPrefix(pkg.PkgPath, apiStorePkgPath+"/") ||
			pkg.PkgPath == tenantPkgPath ||
			pkg.PkgPath == httpPkgPath ||
			(svcPkgPath != "" && (pkg.PkgPath == svcPkgPath || strings.HasPrefix(pkg.PkgPath, svcPkgPath+"/"))) ||
			pkg.PkgPath == cpModulePath+"/internal/e2e" ||
			pkg.PkgPath == cpModulePath+"/internal/aocli" {
			continue
		}
		for i, file := range pkg.Syntax {
			base := ""
			if i < len(pkg.CompiledGoFiles) {
				base = filepath.Base(pkg.CompiledGoFiles[i])
			}
			reached := make(map[string]struct{})
			visited := newSeededVisited()
			collectTenantRepoMethodsInNode(pkg.TypesInfo, file, tenantPkgPath, pkgByPath, allDecls, ifaceImpls, knownRepoMethods, visited, reached)
			loc := pkg.PkgPath + ":" + base
			for m := range reached {
				addConsumer(m, loc)
			}
		}
	}

	// 2. Walk verified non-CRUD read-only route handlers inside api/http
	// (e.g. GET /api/v1/models -> ConnectionRepo.ListProviderConnections,
	// GET /api/v1/deliveries -> ForgeRepo.ListForgeSyncStates,
	// GET /api/projects/{slug}/graph -> WorkRepo/ExecutionRepo/CatalogRepo),
	// still blocking descent into any route registrar or CRUD handler.
	for fn := range nonCRUDRouteHandlers {
		if blocked[fn] {
			continue
		}
		decl := allDecls[fn]
		if decl == nil || decl.Body == nil {
			continue
		}
		reached := make(map[string]struct{})
		visited := newSeededVisited()
		visited[fn] = true
		collectTenantRepoMethodsInNode(httpPkg.TypesInfo, decl.Body, tenantPkgPath, pkgByPath, allDecls, ifaceImpls, knownRepoMethods, visited, reached)
		loc := httpPkgPath + ":" + funcLocationTag(httpPkg, fn)
		for m := range reached {
			addConsumer(m, loc)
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
//     config struct (including zero-value composite literals and var cfg ...)
//     with a MultiTenant or RequireTenant bool field must set it to constant true.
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
	seenZeroValueMultiTenantVars := make(map[string]bool)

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
			if isAOControlPkg {
				violations = append(violations, auditAOControlMultiTenantStructWiring(pkg, file, seenZeroValueMultiTenantVars)...)
			}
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
	for _, key := range sortedKeys(trackedAOControlZeroValueMultiTenantVars) {
		if !seenZeroValueMultiTenantVars[key] {
			violations = append(violations, "stale trackedAOControlZeroValueMultiTenantVars entry: "+key+" (var now sets MultiTenant=true or MultiTenant was removed; delete this ratchet entry)")
		}
	}

	if len(violations) > 0 {
		t.Fatalf("persistence/transport boundary violations:\n- %s", strings.Join(violations, "\n- "))
	}
}

// requiredMultiTenantFields returns any bool fields named MultiTenant or
// RequireTenant on t (when t or *t is a named struct).
func requiredMultiTenantFields(t types.Type) (*types.Named, []string) {
	named, ok := namedStructType(t)
	if !ok {
		return nil, nil
	}
	st, ok := named.Underlying().(*types.Struct)
	if !ok {
		return nil, nil
	}
	var fields []string
	for f := range st.Fields() {
		if (f.Name() == "MultiTenant" || f.Name() == "RequireTenant") && isBoolType(f.Type()) {
			fields = append(fields, f.Name())
		}
	}
	sort.Strings(fields)
	return named, fields
}

// auditAOControlMultiTenantStructWiring implements check 5b in cmd/ao-control:
// every composite literal (both populated AND zero-value `T{}` outside error
// returns `return T{}, err`) AND every zero-value `var cfg T` of a struct
// containing MultiTenant or RequireTenant bool fields MUST set every such
// field to constant true (either inside the literal or via explicit
// `v.<Field> = true` in the enclosing function body).
func auditAOControlMultiTenantStructWiring(pkg *packages.Package, file *ast.File, seenTracked map[string]bool) []string {
	var violations []string

	// Index unconditional constant-true field assignments within the same block
	// as each declaration (assignments inside if/for/switch branches do NOT
	// satisfy always-multi-tenant), plus zero-value literal targets and
	// idiomatic error-return zero values (`return T{}, err`).
	assignedTrue := make(map[*types.Var]map[string]bool)
	zeroLitAssignedVar := make(map[*ast.CompositeLit]*types.Var)
	errorReturnZeroLits := make(map[*ast.CompositeLit]bool)

	recordLitTarget := func(rhs ast.Expr, target *types.Var) {
		if lit := unwrapCompositeLit(rhs); lit != nil && len(lit.Elts) == 0 {
			zeroLitAssignedVar[lit] = target
		}
	}

	recordUnconditionalAssigns := func(stmts []ast.Stmt) {
		for _, stmt := range stmts {
			assign, ok := stmt.(*ast.AssignStmt)
			if !ok || len(assign.Lhs) != len(assign.Rhs) {
				continue
			}
			for i, lhs := range assign.Lhs {
				target, ok := lhs.(*ast.SelectorExpr)
				if !ok || (target.Sel.Name != "MultiTenant" && target.Sel.Name != "RequireTenant") {
					continue
				}
				if !evalBoolConstantTrue(pkg.TypesInfo, assign.Rhs[i]) {
					continue
				}
				if baseIdent, ok := unwrapParens(target.X).(*ast.Ident); ok {
					if v := resolvedVar(pkg.TypesInfo, baseIdent); v != nil {
						if assignedTrue[v] == nil {
							assignedTrue[v] = make(map[string]bool)
						}
						assignedTrue[v][target.Sel.Name] = true
					}
				}
			}
		}
	}

	ast.Inspect(file, func(n ast.Node) bool {
		switch node := n.(type) {
		case *ast.BlockStmt:
			// Only direct statements in the same block where a variable is
			// declared (or in an enclosing unconditional block) count as
			// unconditional assignments; conditional branches inside if/for/switch
			// belong to their own nested BlockStmt and are ignored for outer vars.
			declaredHere := make(map[*types.Var]bool)
			for _, stmt := range node.List {
				switch s := stmt.(type) {
				case *ast.DeclStmt:
					if gd, ok := s.Decl.(*ast.GenDecl); ok {
						for _, spec := range gd.Specs {
							if vs, ok := spec.(*ast.ValueSpec); ok {
								for _, name := range vs.Names {
									if v := resolvedVar(pkg.TypesInfo, name); v != nil {
										declaredHere[v] = true
									}
								}
							}
						}
					}
				case *ast.AssignStmt:
					for _, lhs := range s.Lhs {
						if ident, ok := lhs.(*ast.Ident); ok {
							if v, ok := pkg.TypesInfo.Defs[ident].(*types.Var); ok {
								declaredHere[v] = true
							}
						}
					}
				}
			}
			// Record unconditional assignments to variables declared in this block.
			for _, stmt := range node.List {
				assign, ok := stmt.(*ast.AssignStmt)
				if !ok || len(assign.Lhs) != len(assign.Rhs) {
					continue
				}
				for i, lhs := range assign.Lhs {
					target, ok := lhs.(*ast.SelectorExpr)
					if !ok || (target.Sel.Name != "MultiTenant" && target.Sel.Name != "RequireTenant") {
						continue
					}
					if !evalBoolConstantTrue(pkg.TypesInfo, assign.Rhs[i]) {
						continue
					}
					if baseIdent, ok := unwrapParens(target.X).(*ast.Ident); ok {
						if v := resolvedVar(pkg.TypesInfo, baseIdent); v != nil && declaredHere[v] {
							if assignedTrue[v] == nil {
								assignedTrue[v] = make(map[string]bool)
							}
							assignedTrue[v][target.Sel.Name] = true
						}
					}
				}
			}
		case *ast.FuncDecl:
			if node.Body != nil {
				recordUnconditionalAssigns(node.Body.List)
			}
		case *ast.ReturnStmt:
			// `return T{}, err` where last result is a non-nil error expression.
			if len(node.Results) >= 2 && !isNilIdent(node.Results[len(node.Results)-1]) {
				lastType := pkg.TypesInfo.TypeOf(node.Results[len(node.Results)-1])
				if lastType != nil && lastType.String() == "error" {
					for _, res := range node.Results[:len(node.Results)-1] {
						if lit := unwrapCompositeLit(res); lit != nil && len(lit.Elts) == 0 {
							errorReturnZeroLits[lit] = true
						}
					}
				}
			}
		case *ast.AssignStmt:
			if len(node.Lhs) != len(node.Rhs) {
				return true
			}
			for i, lhs := range node.Lhs {
				if target, ok := lhs.(*ast.Ident); ok {
					if v := resolvedVar(pkg.TypesInfo, target); v != nil {
						recordLitTarget(node.Rhs[i], v)
					}
				}
			}
		case *ast.ValueSpec:
			if len(node.Names) == len(node.Values) {
				for i, name := range node.Names {
					if v := resolvedVar(pkg.TypesInfo, name); v != nil {
						recordLitTarget(node.Values[i], v)
					}
				}
			}
		}
		return true
	})

	ast.Inspect(file, func(n ast.Node) bool {
		switch node := n.(type) {
		case *ast.CompositeLit:
			if errorReturnZeroLits[node] {
				return true
			}
			named, reqFields := requiredMultiTenantFields(pkg.TypesInfo.TypeOf(node))
			if len(reqFields) == 0 {
				return true
			}
			requiredTrue := make(map[string]bool, len(reqFields))
			for _, f := range reqFields {
				requiredTrue[f] = false
			}
			if len(node.Elts) > 0 {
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
				return true
			}

			// Zero-value composite literal (len(node.Elts) == 0): fail unless
			// assigned to a variable that explicitly sets every required field
			// to constant true.
			targetVar := zeroLitAssignedVar[node]
			for _, fieldName := range reqFields {
				if targetVar == nil || !assignedTrue[targetVar][fieldName] {
					pos := pkg.Fset.Position(node.Pos())
					violations = append(violations, pos.String()+": always-multi-tenant violation: zero-value "+named.Obj().Name()+"{} never assigns "+fieldName+" = true")
				}
			}

		case *ast.ValueSpec:
			if len(node.Values) != 0 {
				return true
			}
			for _, name := range node.Names {
				if name.Name == "_" {
					continue
				}
				v := resolvedVar(pkg.TypesInfo, name)
				if v == nil {
					continue
				}
				named, reqFields := requiredMultiTenantFields(v.Type())
				if len(reqFields) == 0 {
					continue
				}
				missing := false
				for _, fieldName := range reqFields {
					if !assignedTrue[v][fieldName] {
						missing = true
						break
					}
				}
				if !missing {
					continue
				}
				pos := pkg.Fset.Position(name.Pos())
				key := "cmd/ao-control/" + filepath.Base(pos.Filename) + ":" + name.Name
				if _, tracked := trackedAOControlZeroValueMultiTenantVars[key]; tracked {
					seenTracked[key] = true
					continue
				}
				for _, fieldName := range reqFields {
					if !assignedTrue[v][fieldName] {
						violations = append(violations, pos.String()+": always-multi-tenant violation: var "+name.Name+" ("+named.Obj().Name()+") never assigns "+fieldName+" = true")
					}
				}
			}
		}
		return true
	})

	return violations
}

func isNilIdent(expr ast.Expr) bool {
	ident, ok := unwrapParens(expr).(*ast.Ident)
	return ok && ident.Name == "nil"
}

func unwrapCompositeLit(expr ast.Expr) *ast.CompositeLit {
	expr = unwrapParens(expr)
	if u, ok := expr.(*ast.UnaryExpr); ok && u.X != nil {
		expr = unwrapParens(u.X)
	}
	lit, _ := expr.(*ast.CompositeLit)
	return lit
}

// TestArch_HTTPRoutesAuthCoverage inspects EVERY (*http.ServeMux).Handle and
// HandleFunc registration across ALL non-test packages in control-plane/...
// using go/types + AST resolution (zero untyped wrapper string heuristics):
//  1. In internal/api/http:
//     - Every route pattern must be a string constant.
//     - Every route must be wrapped in a real blocking *Authenticator middleware
//     (Protect, RequireAuthenticated, RequireRole, RequireOperator,
//     RequirePlanner, RequireApprover, RequireTenantContext,
//     RequirePlatformAdmin) — resolved transitively through local variables
//     and closures — or appear in explicitPublicOrCustomAuthRoutes.
//     (Non-blocking Authenticate and CSRF-only RequireOrigin do NOT count.)
//     - Every mutating route (POST/PUT/PATCH/DELETE) must enforce CSRF origin
//     validation (RequireOrigin, RequireCSRF, or Protect(..., RequireCSRF: true)),
//     or be verified to call internal CSRF checks, or be an explicit non-cookie
//     webhook, or be tracked in the fail-closed trackedCSRFGaps burn-down map.
//  2. Outside internal/api/http:
//     - Every ServeMux registration across all other control-plane packages
//     must appear in explicitNonAPIHTTPRoutes (fail-closed on additions and
//     stale entries).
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

	httpIdx := newPkgExprIndex(httpPkg)
	seenAllowlistedAuth := make(map[string]bool)
	seenSkipTenantContext := make(map[string]bool)
	seenNonCookieCSRF := make(map[string]bool)
	seenInternalCSRF := make(map[string]bool)
	seenTrackedCSRFGap := make(map[string]bool)
	seenNonAPIHTTP := make(map[string]bool)

	totalAPIHTTPRoutes := 0
	totalNonAPIHTTPRoutes := 0
	var violations []string

	// 1. Mechanically verify TypedRouter.HandleTenant itself enforces blocking
	// *Authenticator + CSRF middleware, then audit every route in
	// internal/api/http:
	//   - Zero raw (*http.ServeMux).Handle / HandleFunc or http.Handle /
	//     HandleFunc calls are permitted outside (*TypedRouter).HandleTenant
	//     and (*TypedRouter).HandlePublic in typed_router.go.
	//   - Every route must go through TypedRouter.HandleTenant / HandleTenantFunc
	//     or TypedRouter.HandlePublic / HandlePublicFunc with a constant pattern.
	violations = append(violations, verifyTypedRouterImplementation(httpIdx)...)

	for i, file := range httpPkg.Syntax {
		base := ""
		if i < len(httpPkg.CompiledGoFiles) {
			base = filepath.Base(httpPkg.CompiledGoFiles[i])
		}
		for _, decl := range file.Decls {
			enclosingMethod, isTypedRouterMethod := enclosingTypedRouterMethod(httpPkg.TypesInfo, decl)
			ast.Inspect(decl, func(n ast.Node) bool {
				call, ok := n.(*ast.CallExpr)
				if !ok {
					return true
				}
				pos := httpPkg.Fset.Position(call.Pos())

				// 1a. Forbid raw ServeMux registrations outside
				// (*TypedRouter).HandleTenant / (*TypedRouter).HandlePublic.
				if isServeMuxRegistration(httpPkg.TypesInfo, call) {
					allowedRawMux := base == "typed_router.go" && isTypedRouterMethod &&
						(enclosingMethod == "HandleTenant" || enclosingMethod == "HandlePublic")
					if !allowedRawMux {
						violations = append(violations, pos.String()+": raw ServeMux registration forbidden in api/http outside (*TypedRouter).HandleTenant/HandlePublic; use TypedRouter")
					}
					return true
				}

				tr, isTyped := resolveTypedRouterCall(httpPkg.TypesInfo, call)
				if !isTyped {
					return true
				}
				// Exempt only the direct Func -> Handler delegating calls inside
				// (*TypedRouter).HandleTenantFunc / HandlePublicFunc.
				if base == "typed_router.go" && isTypedRouterMethod &&
					((enclosingMethod == "HandleTenantFunc" && tr.method == "HandleTenant") ||
						(enclosingMethod == "HandlePublicFunc" && tr.method == "HandlePublic")) {
					return true
				}
				pattern, ok := evalStringConstant(httpPkg.TypesInfo, tr.patternExpr)
				if !ok {
					violations = append(violations, pos.String()+": TypedRouter route pattern in api/http must be a statically resolvable string constant")
					return true
				}
				totalAPIHTTPRoutes++

				// 1b. Auth & TenantContext coverage:
				//   - HandleTenant enforces blocking *Authenticator middleware
				//     structurally AND enforces RequireTenantContext unless
				//     explicitly allowlisted in explicitSkipTenantContextRoutes.
				//   - HandlePublic ALWAYS requires a non-empty constant
				//     justification AND explicit membership in
				//     explicitPublicOrCustomAuthRoutes (even if its handler
				//     wraps auth middleware, so HandlePublic can never silently
				//     bypass RequireTenantContext).
				if tr.isTenant {
					enforcesTenant := routeSecurityEnforcesTenantContext(httpPkg.TypesInfo, tr.policyExpr)
					_, skipAllowed := explicitSkipTenantContextRoutes[pattern]
					switch {
					case enforcesTenant && skipAllowed:
						violations = append(violations, pos.String()+": stale explicitSkipTenantContextRoutes entry "+pattern+": route now enforces tenant context; remove it")
					case !enforcesTenant && skipAllowed:
						seenSkipTenantContext[pattern] = true
					case !enforcesTenant && !skipAllowed:
						violations = append(violations, pos.String()+": HTTP route "+pattern+" disables or obscures SkipTenantContext without appearing in explicitSkipTenantContextRoutes")
					}
				} else {
					just, ok := evalStringConstant(httpPkg.TypesInfo, tr.policyExpr)
					if !ok || strings.TrimSpace(just) == "" {
						violations = append(violations, pos.String()+": TypedRouter."+tr.method+" for "+pattern+" must provide a non-empty constant justification")
					}
					if _, allowed := explicitPublicOrCustomAuthRoutes[pattern]; allowed {
						seenAllowlistedAuth[pattern] = true
					} else {
						violations = append(violations, pos.String()+": HTTP route "+pattern+" registered via "+tr.method+" is not in explicitPublicOrCustomAuthRoutes (use HandleTenant for authenticated routes)")
					}
				}

				// 1c. CSRF coverage for mutating routes (POST/PUT/PATCH/DELETE).
				if isMutatingHTTPPattern(pattern) {
					var hasMuxCSRF bool
					if tr.isTenant {
						hasMuxCSRF = routeSecurityEnforcesDefaultCSRF(httpPkg.TypesInfo, tr.policyExpr) ||
							exprHasCSRFWrapper(httpIdx, tr.handlerExpr, nil, nil)
					} else {
						hasMuxCSRF = exprHasCSRFWrapper(httpIdx, tr.handlerExpr, nil, nil)
					}
					hasInternalCSRF := !hasMuxCSRF && handlerCallsInternalCSRF(httpIdx, tr.handlerExpr)
					_, isNonCookie := explicitNonCookieCSRFRoutes[pattern]
					_, isInternalAllow := explicitInternalCSRFRoutes[pattern]
					_, isTrackedGap := trackedCSRFGaps[pattern]

					switch {
					case hasMuxCSRF:
						if isTrackedGap {
							violations = append(violations, pos.String()+": stale trackedCSRFGaps entry "+pattern+": route now enforces mux-level CSRF; remove it from trackedCSRFGaps")
						}
						if isInternalAllow {
							violations = append(violations, pos.String()+": stale explicitInternalCSRFRoutes entry "+pattern+": route now enforces mux-level CSRF; remove it")
						}
						if isNonCookie {
							violations = append(violations, pos.String()+": stale explicitNonCookieCSRFRoutes entry "+pattern+": route now enforces mux-level CSRF; remove it")
						}
					case hasInternalCSRF:
						if isTrackedGap {
							violations = append(violations, pos.String()+": stale trackedCSRFGaps entry "+pattern+": handler now calls internal CSRF check; remove it from trackedCSRFGaps")
						} else if isInternalAllow {
							seenInternalCSRF[pattern] = true
						} else {
							violations = append(violations, pos.String()+": mutating route "+pattern+" checks CSRF internally rather than at mux registration and is not listed in explicitInternalCSRFRoutes")
						}
					case isNonCookie:
						seenNonCookieCSRF[pattern] = true
					case isTrackedGap:
						seenTrackedCSRFGap[pattern] = true
					case isInternalAllow:
						violations = append(violations, pos.String()+": explicitInternalCSRFRoutes entry "+pattern+" does not call RequireOrigin/RequireCSRF/checkOrigin in its handler call graph")
					default:
						violations = append(violations, pos.String()+": mutating HTTP route "+pattern+" registered without CSRF middleware (TypedRouter default CSRF, RequireOrigin, RequireCSRF, or Protect{RequireCSRF:true})")
					}
				}
				return true
			})
		}
	}

	// 2. Audit every ServeMux route across ALL non-api/http control-plane packages.
	for _, pkg := range pkgs {
		if pkg.PkgPath == apiHTTPPkgPath {
			continue
		}
		relPkg := strings.TrimPrefix(pkg.PkgPath, cpModulePath+"/")
		for _, file := range pkg.Syntax {
			ast.Inspect(file, func(n ast.Node) bool {
				call, ok := n.(*ast.CallExpr)
				if !ok {
					return true
				}
				sm, ok := resolveServeMuxCall(pkg.TypesInfo, call)
				if !ok {
					return true
				}
				totalNonAPIHTTPRoutes++
				pattern, ok := evalStringConstant(pkg.TypesInfo, sm.patternExpr)
				if !ok {
					pattern = types.ExprString(sm.patternExpr)
				}
				key := relPkg + ":" + pattern
				if _, allowed := explicitNonAPIHTTPRoutes[key]; allowed {
					seenNonAPIHTTP[key] = true
				} else {
					pos := pkg.Fset.Position(call.Pos())
					violations = append(violations, pos.String()+": unregistered non-api/http ServeMux route "+key+" (add auth verification and review before adding to explicitNonAPIHTTPRoutes)")
				}
				return true
			})
		}
	}

	if totalAPIHTTPRoutes == 0 {
		t.Fatal("discovered 0 HTTP routes in control-plane/internal/api/http")
	}
	if totalNonAPIHTTPRoutes == 0 {
		t.Fatal("discovered 0 non-api/http HTTP routes across control-plane/...")
	}

	for _, pattern := range sortedKeys(explicitPublicOrCustomAuthRoutes) {
		if !seenAllowlistedAuth[pattern] {
			violations = append(violations, "stale explicitPublicOrCustomAuthRoutes entry: "+pattern+" (route no longer registered via HandlePublic)")
		}
	}
	for _, pattern := range sortedKeys(explicitSkipTenantContextRoutes) {
		if !seenSkipTenantContext[pattern] {
			violations = append(violations, "stale explicitSkipTenantContextRoutes entry: "+pattern+" (route no longer skips tenant context)")
		}
	}
	for _, pattern := range sortedKeys(explicitNonCookieCSRFRoutes) {
		if !seenNonCookieCSRF[pattern] {
			violations = append(violations, "stale explicitNonCookieCSRFRoutes entry: "+pattern)
		}
	}
	for _, pattern := range sortedKeys(explicitInternalCSRFRoutes) {
		if !seenInternalCSRF[pattern] {
			violations = append(violations, "stale explicitInternalCSRFRoutes entry: "+pattern)
		}
	}
	for _, pattern := range sortedKeys(trackedCSRFGaps) {
		if !seenTrackedCSRFGap[pattern] {
			violations = append(violations, "stale trackedCSRFGaps entry: "+pattern+" (remove it now that CSRF is enforced)")
		}
	}
	for _, key := range sortedKeys(explicitNonAPIHTTPRoutes) {
		if !seenNonAPIHTTP[key] {
			violations = append(violations, "stale explicitNonAPIHTTPRoutes entry: "+key+" (route no longer registered)")
		}
	}

	if len(violations) > 0 {
		t.Fatalf("HTTP route auth/CSRF coverage audit failed:\n- %s", strings.Join(violations, "\n- "))
	}
}

// TestArch_SealedPrincipalAndAuthBoundaries mechanically enforces that:
//  1. No non-test production package imports control-plane/internal/authtest.
//  2. Only the authentication boundary (control-plane/internal/api/http),
//     domain itself, and test-only authtest helper package may reference
//     domain.NewVerifiedPrincipal, domain.ContextWithVerifiedPrincipal, or
//     domain.Principal.WithTenantAndRoles in non-test code — checked via full
//     go/types Uses and Selections tables so dot-imports, function-value
//     aliases, parentheses, callback indirection, and method expressions are
//     all caught fail-closed.
func TestArch_SealedPrincipalAndAuthBoundaries(t *testing.T) {
	pkgs := loadControlPlanePackages(t)
	const (
		authtestPkgPath = cpModulePath + "/internal/authtest"
		domainPkgPath   = cpModulePath + "/internal/api/domain"
	)

	var violations []string
	for _, pkg := range pkgs {
		if pkg.PkgPath == authtestPkgPath {
			continue
		}
		for _, impPath := range sortedKeys(pkg.Imports) {
			if impPath == authtestPkgPath {
				violations = append(violations, pkg.PkgPath+": production package must not import "+authtestPkgPath)
			}
		}
		if pkg.PkgPath == apiHTTPPkgPath || pkg.PkgPath == domainPkgPath {
			continue
		}
		violations = append(violations, auditSealedPrincipalReferences(pkg.Fset, pkg.TypesInfo)...)
	}

	if len(violations) > 0 {
		t.Fatalf("sealed principal & auth boundary audit failed:\n- %s", strings.Join(violations, "\n- "))
	}
}

func forbiddenSealedPrincipalFunc(fn *types.Func) (string, bool) {
	const domainPkgPath = cpModulePath + "/internal/api/domain"
	if fn == nil || fn.Pkg() == nil || fn.Pkg().Path() != domainPkgPath {
		return "", false
	}
	if sig, ok := fn.Type().(*types.Signature); ok && sig.Recv() != nil {
		if named, ok := namedStructType(sig.Recv().Type()); ok &&
			named.Obj().Pkg() != nil &&
			named.Obj().Pkg().Path() == domainPkgPath &&
			named.Obj().Name() == "Principal" &&
			fn.Name() == "WithTenantAndRoles" {
			return domainPkgPath + ".Principal.WithTenantAndRoles", true
		}
		return "", false
	}
	switch fn.Name() {
	case "NewVerifiedPrincipal", "ContextWithVerifiedPrincipal":
		return domainPkgPath + "." + fn.Name(), true
	default:
		return "", false
	}
}

func auditSealedPrincipalReferences(fset *token.FileSet, info *types.Info) []string {
	if info == nil {
		return nil
	}
	type hit struct {
		pos  token.Position
		qual string
	}
	seen := make(map[string]struct{})
	var hits []hit
	record := func(p token.Pos, qual string) {
		pos := fset.Position(p)
		key := pos.String() + "|" + qual
		if _, dup := seen[key]; dup {
			return
		}
		seen[key] = struct{}{}
		hits = append(hits, hit{pos: pos, qual: qual})
	}

	for ident, obj := range info.Uses {
		fn, ok := obj.(*types.Func)
		if !ok {
			continue
		}
		if qual, banned := forbiddenSealedPrincipalFunc(fn); banned {
			record(ident.Pos(), qual)
		}
	}
	for sel, selection := range info.Selections {
		if selection == nil {
			continue
		}
		fn, ok := selection.Obj().(*types.Func)
		if !ok {
			continue
		}
		if qual, banned := forbiddenSealedPrincipalFunc(fn); banned {
			record(sel.Sel.Pos(), qual)
		}
	}

	slices.SortFunc(hits, func(a, b hit) int {
		if c := strings.Compare(a.pos.Filename, b.pos.Filename); c != 0 {
			return c
		}
		if a.pos.Line != b.pos.Line {
			if a.pos.Line < b.pos.Line {
				return -1
			}
			return 1
		}
		if a.pos.Column != b.pos.Column {
			if a.pos.Column < b.pos.Column {
				return -1
			}
			return 1
		}
		return strings.Compare(a.qual, b.qual)
	})

	violations := make([]string, 0, len(hits))
	for _, h := range hits {
		violations = append(violations, h.pos.String()+": forbidden production reference to "+h.qual+" outside internal/api/http authentication boundary")
	}
	return violations
}
