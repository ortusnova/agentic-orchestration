import ael
import ael.ref
import ael.impl
import ext
import packs.security as security

# ============================================================================
# Control-Plane Internal Modules (Mapped to Current control-plane/ Packages)
# ============================================================================

ext.Module("billing") {
    parent = ref.component("ao_control")
    visibility = "internal"
    title = "Billing Modes, Pricing & Subscription Quota Estimator"
    statement = "Pure leaf package owning normalized billing modes, model USD pricing, usage accounting DTOs, and empirical subscription rolling-window quota estimation shared across egress and acp_gateway."
    runtime = "in_process_go_package"
    forbids = [
        ael.Forbid(ref.component("cp_egress")) { reason = "Billing leaf package never imports egress proxy code." }
        ael.Forbid(ref.component("acp_gateway")) { reason = "Billing leaf package never imports ACP gateway code." }
        ael.Forbid(ref.component("romcp")) { reason = "Billing leaf package never imports read-only MCP handlers." }
        ael.Forbid(ref.component("workstream_dispatch")) { reason = "Billing leaf package never imports workstream dispatchers." }
        ael.Forbid(ref.component("channel_adapters")) { reason = "Billing leaf package never imports external chat adapters." }
        ael.Forbid(ref.component("attempt_tokens")) { reason = "Billing leaf package never imports attempt token services." }
        ael.Forbid(ref.component("bundle_store")) { reason = "Billing leaf package never imports bundle storage." }
        ael.Forbid(ref.component("cnpg")) { reason = "Billing leaf package never imports database/sql or SQL drivers." }
    ]
}

ext.Module("api_domain") {
    parent = ref.component("ao_control")
    visibility = "internal"
    title = "Control-Plane Canonical Domain Core"
    statement = "Pure Go canonical domain types (Principal, Epic, Story, ApprovalRecord, Workstream, Delivery, AttentionItem, Escalation, Goal, Session, HITLApproval), RBAC approval validation, and state-transition invariants with zero SQL or HTTP/JSON transport coupling."
    runtime = "in_process_go_package"
    preserves = [ref.invariant("rbac_approvals_authoritative")]
    forbids = [
        ael.Forbid(ref.component("api_store_tenant")) { reason = "Domain core never imports SQL persistence or migration internals." }
        ael.Forbid(ref.component("api_store_system")) { reason = "Domain core never imports SQL persistence or migration internals." }
        ael.Forbid(ref.component("cp_egress")) { reason = "Domain core never imports egress proxy internals." }
        ael.Forbid(ref.component("acp_gateway")) { reason = "Domain core never imports ACP gateway internals." }
        ael.Forbid(ref.component("romcp")) { reason = "Domain core never imports read-only MCP handlers." }
        ael.Forbid(ref.component("workstream_dispatch")) { reason = "Domain core never imports workstream dispatchers." }
        ael.Forbid(ref.component("channel_adapters")) { reason = "Domain core never imports external chat adapters." }
        ael.Forbid(ref.component("attempt_tokens")) { reason = "Domain core never imports attempt token services." }
        ael.Forbid(ref.component("bundle_store")) { reason = "Domain core never imports bundle storage." }
        ael.Forbid(ref.component("cnpg")) { reason = "Domain core never imports SQL drivers or database packages." }
    ]
}

ext.Module("authtest") {
    parent = ref.component("ao_control")
    visibility = "internal"
    title = "Test-Only Verified Principal & Auth Context Helpers"
    statement = "Test-only verified domain.Principal builders and context injection helpers strictly forbidden from non-test production code via depguard (no-authtest-in-prod) and archtest."
    runtime = "in_process_go_package"
    uses = [
        ael.Use(ref.component("api_domain")) { purpose = "Construct sealed verified domain.Principal instances and attach verified auth/tenant contexts in tests." }
    ]
    forbids = [
        ael.Forbid(ref.component("api_http")) { reason = "Test auth helpers stay below api_http to remain importable by package apihttp tests without cycles." }
        ael.Forbid(ref.component("api_store_tenant")) { reason = "Test auth helpers never import SQL persistence." }
        ael.Forbid(ref.component("api_store_system")) { reason = "Test auth helpers never import SQL persistence." }
        ael.Forbid(ref.component("cnpg")) { reason = "Test auth helpers never import database/sql or SQL drivers." }
    ]
}

ext.Module("api_store_tenant") {
    parent = ref.component("ao_control")
    visibility = "internal"
    title = "Tenant-Scoped Unit-of-Work Repositories & Migrations"
    statement = "Per-entity repositories (WorkRepo, ApprovalRepo, ExecutionRepo, ForgeRepo, SessionRepo, ConnectionRepo, CatalogRepo, MeteringRepo) managing workclasses, usage_records, execution_attempts, provider_routes, and core ledger entities strictly within Store.Read / Store.WithTx under a verified non-empty domain.TenantID, composite (tenant_id, id) keys, and PostgreSQL FORCE ROW LEVEL SECURITY."
    runtime = "in_process_go_package"
    preserves = [
        ref.invariant("rbac_approvals_authoritative"),
        ref.invariant("tenant_data_isolation"),
        ref.invariant("write_to_effect_control_plane_wiring"),
    ]
    uses = [
        ael.Use(ref.component("api_domain")) { purpose = "Persist and validate canonical tenant-scoped domain records and fail-closed RBAC approval transitions." }
        ael.Use(ref.component("openspec")) { purpose = "Validate and import optional Git-versioned OpenSpec plans, breakdowns, and story DAGs via PlanSyncer." }
        ael.Use(ref.component("cnpg")) { purpose = "Store authoritative tenant-isolated execution state, interactive sessions, workstreams, stories, durable HITL approvals, and append-only approval_audit rows." }
    ]
    forbids = [
        ael.Forbid(ref.component("cp_egress")) { reason = "Tenant persistence store stays decoupled from egress proxy internals." }
        ael.Forbid(ref.component("acp_gateway")) { reason = "Tenant persistence store stays decoupled from ACP gateway internals." }
        ael.Forbid(ref.component("romcp")) { reason = "Tenant persistence store never imports read-only observability MCP handlers." }
        ael.Forbid(ref.component("channel_adapters")) { reason = "Tenant persistence store never imports external chat adapters." }
    ]
}

ext.Module("api_store_system") {
    parent = ref.component("ao_control")
    visibility = "internal"
    title = "System Registry Store, Root Store UoW & Embedded Migrations"
    statement = "Root Store lifecycle (Open, System, Read, WithTx, Ping, TryAdvisoryLock), embedded versioned SQL migrations (001-008), and SystemRepos for global tenants, tenant_memberships, and tenant-bound control_tokens."
    runtime = "in_process_go_package"
    preserves = [ref.invariant("tenant_data_isolation")]
    uses = [
        ael.Use(ref.component("api_domain")) { purpose = "Validate canonical Tenant, TenantMembership, and TenantID values." }
        ael.Use(ref.component("api_store_tenant")) { purpose = "Construct tenant-scoped Repos inside Store.Read and Store.WithTx." }
        ael.Use(ref.component("cnpg")) { purpose = "Open CNPG PostgreSQL or pure-Go SQLite connections, apply migrations, and manage transactions." }
    ]
    forbids = [
        ael.Forbid(ref.component("cp_egress")) { reason = "System persistence store stays decoupled from egress proxy internals." }
        ael.Forbid(ref.component("acp_gateway")) { reason = "System persistence store stays decoupled from ACP gateway internals." }
        ael.Forbid(ref.component("romcp")) { reason = "System persistence store never imports read-only observability MCP handlers." }
        ael.Forbid(ref.component("channel_adapters")) { reason = "System persistence store never imports external chat adapters." }
    ]
}

ext.Module("cp_ports") {
    parent = ref.component("ao_control")
    visibility = "internal"
    title = "Control-Plane Extension-Point Ports & Interfaces"
    statement = "Pure dependency-free extension-point interfaces (Orchestrator, IdentityProvider, ForgeProvider, ObservabilityProvider) decoupling control-plane modules from vendor SDKs and third-party protocols."
    runtime = "in_process_go_package"
    uses = [
        ael.Use(ref.component("api_domain")) { purpose = "Reference canonical domain.Principal, domain.TenantID, domain.Role, and domain.ForgeKind types in extension-point contracts." }
    ]
    forbids = [
        ael.Forbid(ref.component("cnpg")) { reason = "Ports package is pure interface contracts and never imports SQL drivers." }
        ael.Forbid(ref.component("hatchet")) { reason = "Ports package stays vendor-neutral and never imports Hatchet SDKs." }
        ael.Forbid(ref.component("cp_egress")) { reason = "Ports package never imports egress proxy internals." }
        ael.Forbid(ref.component("acp_gateway")) { reason = "Ports package never imports ACP gateway internals." }
        ael.Forbid(ref.component("romcp")) { reason = "Ports package never imports read-only MCP internals." }
        ael.Forbid(ref.component("channel_adapters")) { reason = "Ports package never imports chat adapters." }
        ael.Forbid(ref.component("web_ui")) { reason = "Ports package never imports embedded SPA handlers." }
    ]
}

ext.Module("cp_forge") {
    parent = ref.component("ao_control")
    visibility = "internal"
    title = "Git Forge Providers & Webhook Verifiers"
    statement = "GitHub and Forgejo implementations of ports.ForgeProvider encapsulating REST closed-PR pagination, commit message lookup, rate-limit parsing, and fail-closed HMAC webhook signature verification."
    runtime = "in_process_go_package"
    implements = [ref.interface("forge_provider")]
    uses = [
        ael.Use(ref.component("pkg_httpx")) { purpose = "Enforce post-DNS SSRF IP filtering, redirect guards, and TLS 1.2+ on outbound Git forge HTTP calls." }
        ael.Use(ref.component("pkg_secret")) { purpose = "Hold Git forge API bearer tokens in self-redacting secret.Secret values." }
        ael.Use(ref.component("api_domain")) { purpose = "Use canonical domain.ForgeKind identifiers." }
        ael.Use(ref.component("cp_ports")) { purpose = "Implement ports.ForgeProvider, ports.ForgeClient, and normalized ForgePR/WebhookPREvent contracts." }
        ael.Use(ref.component("forge_and_specs")) { purpose = "Query GitHub and Forgejo REST APIs for closed PRs and merge commit messages." }
    ]
    forbids = [
        ael.Forbid(ref.component("cnpg")) { reason = "Forge adapters are pure wire clients and never import SQL drivers." }
        ael.Forbid(ref.component("hatchet")) { reason = "Forge adapters never import orchestrator SDKs." }
        ael.Forbid(ref.component("cp_egress")) { reason = "Forge adapters never import egress proxy internals." }
        ael.Forbid(ref.component("acp_gateway")) { reason = "Forge adapters never import ACP gateway internals." }
        ael.Forbid(ref.component("romcp")) { reason = "Forge adapters never import read-only MCP internals." }
        ael.Forbid(ref.component("channel_adapters")) { reason = "Forge adapters never import chat adapters." }
        ael.Forbid(ref.component("web_ui")) { reason = "Forge adapters never import embedded SPA handlers." }
    ]
}

ext.Module("cp_orchestrator") {
    parent = ref.component("ao_control")
    visibility = "internal"
    title = "Durable Orchestrator Adapter (Hatchet)"
    statement = "Canonical Hatchet v1 REST adapter implementing ports.Orchestrator (workflow trigger, run status, run cancel, worker/run listing, and event emission) shared by control-plane callers."
    runtime = "in_process_go_package"
    uses = [
        ael.Use(ref.component("cp_ports")) { purpose = "Implement ports.Orchestrator and normalized workflow/worker DTOs." }
        ael.Use(ref.component("hatchet")) { via = [ref.interface("hatchet_grpc")], purpose = "Invoke Hatchet v1 REST endpoints for workflow dispatch, status, cancellation, and fleet listing." }
    ]
    forbids = [
        ael.Forbid(ref.component("cnpg")) { reason = "Orchestrator adapter never imports SQL drivers." }
        ael.Forbid(ref.component("cp_egress")) { reason = "Orchestrator adapter never imports egress proxy internals." }
        ael.Forbid(ref.component("acp_gateway")) { reason = "Orchestrator adapter never imports ACP gateway internals." }
        ael.Forbid(ref.component("romcp")) { reason = "Orchestrator adapter never imports read-only MCP internals." }
        ael.Forbid(ref.component("channel_adapters")) { reason = "Orchestrator adapter never imports chat adapters." }
        ael.Forbid(ref.component("web_ui")) { reason = "Orchestrator adapter never imports embedded SPA handlers." }
    ]
}

ext.Module("api_service") {
    parent = ref.component("ao_control")
    visibility = "internal"
    title = "Injectable Core Domain Services"
    statement = "Transport-agnostic, DI-injectable core domain services (TenantService, CatalogService, OnboardingService, TenantWorkClassResolver, AuthMembershipService, StoryService, GoalGateService, GovernanceService, ProviderAuthService, InteractiveSessionService, PlanningService, RemoteTaskService, ForgeSyncService) shared by thin api_http controllers and in-process ao_admin commands (zero net/http, zero api_http, zero raw SQL drivers)."
    runtime = "in_process_go_package"
    preserves = [
        ref.invariant("injectable_core_services"),
        ref.invariant("tenant_data_isolation"),
        ref.invariant("write_to_effect_control_plane_wiring"),
    ]
    uses = [
        ael.Use(ref.component("api_domain")) { purpose = "Enforce canonical domain validation, tenant scoping, and RBAC rules." }
        ael.Use(ref.component("api_store_system")) { purpose = "Execute global tenant, membership, and platform-admin bootstrap transactions via SystemStore." }
        ael.Use(ref.component("api_store_tenant")) { purpose = "Execute tenant-scoped catalog, WorkClass, and metering transactions via Store.Read/WithTx." }
        ael.Use(ref.component("workclass_policy")) { purpose = "Validate and merge tenant WorkClass overlays fail-closed." }
    ]
    forbids = [
        ael.Forbid(ref.component("api_http")) { reason = "Core domain services stay completely decoupled from HTTP transport controllers." }
        ael.Forbid(ref.component("cp_egress")) { reason = "Core domain services stay decoupled from egress proxy internals." }
        ael.Forbid(ref.component("acp_gateway")) { reason = "Core domain services stay decoupled from ACP gateway internals." }
        ael.Forbid(ref.component("romcp")) { reason = "Core domain services never import read-only observability MCP handlers." }
        ael.Forbid(ref.component("workstream_dispatch")) { reason = "Core domain services never import workstream dispatchers." }
        ael.Forbid(ref.component("channel_adapters")) { reason = "Core domain services never import optional external chat adapters." }
        ael.Forbid(ref.component("web_ui")) { reason = "Core domain services never import embedded SPA handlers." }
        ael.Forbid(ref.component("cnpg")) { reason = "Core domain services persist exclusively through api_store_system and api_store_tenant, never database/sql or SQL drivers." }
    ]
}

ext.Module("api_http") {
    parent = ref.component("ao_control")
    visibility = "internal"
    title = "Control-Plane HTTP Auth, RBAC, CSRF & Operator API Transport"
    statement = "HTTP transport layer enforcing Authentik forward-auth, OIDC PKCE/JWKS/Device-Flow, local scrypt + HMAC sessions, Bearer operator tokens, CSRF/Origin checks, fail-closed operator/planner/approver RBAC middleware, and /api/{me,auth/mode,about,login,logout,auth/login,auth/callback} routes."
    runtime = "in_process_go_package"
    implements = [ref.interface("control_api")]
    preserves = [
        ref.invariant("rbac_approvals_authoritative"),
        ref.invariant("tenant_data_isolation"),
        ref.invariant("write_to_effect_control_plane_wiring"),
    ]
    uses = [
        ael.Use(ref.component("api_domain")) { purpose = "Resolve canonical Principal identities, TenantID, normalize RBAC roles, and enforce fail-closed role and MFA checks." }
        ael.Use(ref.component("pkg_httpx")) { purpose = "Enforce canonical post-DNS SSRF filtering, TLS 1.2+, and redirect rejection on OIDC and escalation webhook clients." }
        ael.Use(ref.component("pkg_secret")) { purpose = "Consolidate control-plane HTTP error/log secret scrubbing onto pkg/secret.Redactor." }
        ael.Use(ref.component("api_service")) { purpose = "Delegate tenant, catalog, WorkClass policy, and onboarding business logic to DI-injectable core domain services." }
        ael.Use(ref.component("cp_ports")) { purpose = "Depend on pluggable Orchestrator, IdentityProvider, ForgeProvider, and ObservabilityProvider interfaces." }
        ael.Use(ref.component("cp_forge")) { purpose = "Delegate GitHub/Forgejo API clients and HMAC webhook verification to internal/forge providers." }
        ael.Use(ref.component("cp_orchestrator")) { purpose = "Delegate interactive sandbox lease Hatchet REST calls to the canonical internal/orchestrator adapter." }
        ael.Use(ref.component("api_store_system")) { purpose = "Pass root *store.Store handle through constructor adapters to api_service (zero direct Store.Read/WithTx/System calls enforced by archtest and zero store/system imports enforced by depguard)." }
        ael.Use(ref.component("openspec")) { purpose = "Validate declarative planning stores, build project graphs, and serve change requirement details." }
        ael.Use(ref.component("files_policy")) { purpose = "Validate session workspace bindings and mint/verify HMAC-SHA256 files:// WebDAV capability grants." }
        ael.Use(ref.component("workclass_policy")) { purpose = "Read declarative planning_store project config, derive capability-only interactive session placement, and evaluate canonical WorkClass admission, scope, protected_paths, and budget ceilings fail-closed before dispatch." }
        ael.Use(ref.component("billing")) { purpose = "Normalize billing modes, usage summaries, and empirical subscription quota DTOs for /api/egress/*." }
        ael.Use(ref.component("openobserve")) { purpose = "Propagate W3C traceparent/request correlation and emit OTLP/HTTP trace spans for remote tasks, MCP calls, and interactive session turns." }
        ael.Use(ref.component("idp")) { purpose = "Authenticate human principals via Authentik forward-auth headers, OIDC PKCE/JWKS, and RFC 8628 Device Flow." }
    ]
    forbids = [
        ael.Forbid(ref.component("api_store_tenant")) { reason = "HTTP transport controllers delegate all tenant persistence and domain orchestration to api_service (PRODUCT.md Invariant #3)." }
        ael.Forbid(ref.component("cp_egress")) { reason = "HTTP API layer stays decoupled from egress proxy internals." }
        ael.Forbid(ref.component("acp_gateway")) { reason = "HTTP API layer stays decoupled from ACP gateway internals." }
        ael.Forbid(ref.component("romcp")) { reason = "HTTP API layer stays decoupled from read-only observability MCP handlers." }
        ael.Forbid(ref.component("channel_adapters")) { reason = "HTTP API layer never imports optional external chat adapters." }
        ael.Forbid(ref.component("cnpg")) { reason = "SQL drivers and database connections belong strictly in api_store_system and api_store_tenant, never api_http." }
    ]
}

ext.Module("attempt_tokens") {
    parent = ref.component("ao_control")
    visibility = "internal"
    title = "Attempt Tokens & Scoped GitHub App Forge Minter"
    statement = "Self-contained attempt-token minting, revocation, introspection, and scoped GitHub App installation token minting for HA-safe on-demand egress hydration (mounted in ao-control --role=control)."
    runtime = "in_process_go_package"
    implements = [ref.interface("control_api")]
    uses = [
        ael.Use(ref.component("pkg_httpx")) { purpose = "Enforce post-DNS SSRF IP filtering, redirect rejection, and TLS 1.2+ on outbound GitHub App token requests." }
        ael.Use(ref.component("pkg_secret")) { purpose = "Hold GitHub App PEM private keys in self-redacting secret.Secret values." }
        ael.Use(ref.component("api_domain")) { purpose = "Validate canonical TenantID values for tenant-scoped attempt and session tokens." }
        ael.Use(ref.component("forge_and_specs")) { purpose = "Mint repository-scoped GitHub App installation access tokens." }
        ael.Use(ref.component("api_store_system")) { purpose = "Persist, introspect, and tenant-scoped revoke control_tokens via SystemRepos." }
    ]
    forbids = [
        ael.Forbid(ref.component("cnpg")) { reason = "Token service delegates SQL persistence to api_store_system, never importing SQL drivers directly." }
        ael.Forbid(ref.component("cp_egress")) { reason = "Token service stays decoupled from egress proxy internals." }
        ael.Forbid(ref.component("acp_gateway")) { reason = "Token service stays decoupled from ACP gateway internals." }
        ael.Forbid(ref.component("romcp")) { reason = "Token service never imports read-only observability MCPs." }
        ael.Forbid(ref.component("channel_adapters")) { reason = "Token service never imports external chat adapters." }
        ael.Forbid(ref.component("bundle_store")) { reason = "Token service stays decoupled from bundle storage internals." }
        ael.Forbid(ref.component("web_ui")) { reason = "Token service never imports embedded SPA handlers." }
    ]
}

ext.Module("bundle_store") {
    parent = ref.component("ao_control")
    visibility = "internal"
    title = "Shared Git Seed Bundle & Interactive Checkpoint Store"
    statement = "Authenticated shared storage (local filesystem and S3/MinIO) for Git seed bundles and cross-worker interactive workspace checkpoints (mounted at /api/v1/bundles/ and /api/v1/checkpoints/ in ao-control --role=control)."
    runtime = "in_process_go_package"
    implements = [ref.interface("control_api")]
    uses = [
        ael.Use(ref.component("pkg_httpx")) { purpose = "Enforce post-DNS SSRF IP filtering, redirect rejection, and TLS 1.2+ on outbound S3/MinIO object store calls." }
        ael.Use(ref.component("pkg_secret")) { purpose = "Hold S3/MinIO access key, secret key, and session token in self-redacting secret.Secret values." }
    ]
    forbids = [
        ael.Forbid(ref.component("cp_egress")) { reason = "Bundle store stays decoupled from egress proxy internals." }
        ael.Forbid(ref.component("acp_gateway")) { reason = "Bundle store stays decoupled from ACP gateway internals." }
        ael.Forbid(ref.component("romcp")) { reason = "Bundle store never imports read-only observability MCPs." }
        ael.Forbid(ref.component("channel_adapters")) { reason = "Bundle store never imports external chat adapters." }
        ael.Forbid(ref.component("attempt_tokens")) { reason = "Bundle store stays decoupled from token service internals." }
        ael.Forbid(ref.component("web_ui")) { reason = "Bundle store never imports embedded SPA handlers." }
        ael.Forbid(ref.component("cnpg")) { reason = "Bundle store never imports database/sql or SQL drivers." }
    ]
}

ext.Module("ci_rehearsal") {
    parent = ref.component("ao_control")
    visibility = "internal"
    title = "Outbound PR CI Rehearsal Poller & GitHub Check Runs"
    statement = "Outbound GitHub App PR poller, fail-closed changed-file classifier, authenticated internal trigger endpoint (/api/v1/ci/rehearse), and GitHub Check Run lifecycle manager dispatching warm-vm Hatchet workflows (mounted in ao-control --role=control)."
    runtime = "in_process_go_package"
    implements = [ref.interface("control_api")]
    uses = [
        ael.Use(ref.component("forge_and_specs")) { purpose = "Poll open PRs, fetch changed files, and create/update warm-vm GitHub Check Runs via GitHub App." }
        ael.Use(ref.component("hatchet")) { via = [ref.interface("hatchet_grpc")], purpose = "Dispatch ci-rehearsal workflows with scalar capability DesiredWorkerLabels." }
    ]
    forbids = [
        ael.Forbid(ref.component("cp_egress")) { reason = "CI rehearsal control module stays decoupled from egress proxy internals." }
        ael.Forbid(ref.component("acp_gateway")) { reason = "CI rehearsal control module never imports ACP gateway internals." }
        ael.Forbid(ref.component("romcp")) { reason = "CI rehearsal control module never imports read-only observability MCPs." }
        ael.Forbid(ref.component("channel_adapters")) { reason = "CI rehearsal control module never imports external chat adapters." }
        ael.Forbid(ref.component("cnpg")) { reason = "CI rehearsal control module never imports database/sql or SQL drivers." }
    ]
}

ext.Module("files_policy") {
    parent = ref.component("ao_control")
    visibility = "internal"
    title = "Files Policy, Session Profiles & Capability Grants"
    statement = "Fail-closed files-policy.json loader, workclasses.json x IdP group session profile resolver, workspace binding validator (files://, git://, scratch://), and HMAC-SHA256 WebDAV capability grant minter/verifier (mounted in ao-control --role=control)."
    runtime = "in_process_go_package"
    implements = [ref.interface("control_api")]
    preserves = [ref.invariant("workclass_fail_closed")]
    uses = [
        ael.Use(ref.component("workclass_policy")) { purpose = "Enforce workclasses.json protected_paths and repository scope boundaries." }
    ]
    forbids = [
        ael.Forbid(ref.component("cp_egress")) { reason = "Files policy stays decoupled from egress proxy internals." }
        ael.Forbid(ref.component("acp_gateway")) { reason = "Files policy stays decoupled from ACP gateway internals." }
        ael.Forbid(ref.component("romcp")) { reason = "Files policy never imports read-only observability MCPs." }
        ael.Forbid(ref.component("channel_adapters")) { reason = "Files policy never imports external chat adapters." }
        ael.Forbid(ref.component("bundle_store")) { reason = "Files policy stays decoupled from bundle storage internals." }
        ael.Forbid(ref.component("cnpg")) { reason = "Files policy never imports database/sql or SQL drivers." }
    ]
}

ext.Module("story_dispatcher") {
    parent = ref.component("ao_control")
    visibility = "internal"
    title = "RBAC-Approved Story Dispatcher"
    statement = "Evaluates RBAC approval attestations and canonical workclass_policy fail-closed, mints scoped per-attempt tokens, and triggers Hatchet's engineering Deliverable Adapter for ready stories (mounted in ao-control --role=control)."
    runtime = "in_process_go_package"
    implements = [ref.interface("control_api")]
    preserves = [
        ref.invariant("workclass_fail_closed"),
        ref.invariant("rbac_approvals_authoritative"),
    ]
    uses = [
        ael.Use(ref.component("workclass_policy")) { purpose = "Evaluate canonical WorkClass scope, pre_execute gates, concurrency, open-PR, and budget ceilings fail-closed." }
        ael.Use(ref.component("attempt_tokens")) { purpose = "Mint and fail-closed revoke scoped per-attempt tokens and forge grants." }
        ael.Use(ref.component("cp_ports")) { purpose = "Depend on ports.Orchestrator contracts for workflow dispatch." }
        ael.Use(ref.component("cp_orchestrator")) { purpose = "Delegate Hatchet REST workflow triggering to the canonical internal/orchestrator adapter." }
    ]
    forbids = [
        ael.Forbid(ref.component("cp_egress")) { reason = "Story dispatcher stays decoupled from egress proxy internals." }
        ael.Forbid(ref.component("acp_gateway")) { reason = "Story dispatcher stays decoupled from ACP gateway transport." }
        ael.Forbid(ref.component("romcp")) { reason = "Story dispatcher never imports read-only observability MCPs." }
        ael.Forbid(ref.component("channel_adapters")) { reason = "Story dispatcher never depends on optional external chat adapters." }
        ael.Forbid(ref.component("bundle_store")) { reason = "Story dispatcher stays decoupled from bundle storage internals." }
        ael.Forbid(ref.component("web_ui")) { reason = "Story dispatcher never imports embedded SPA handlers." }
        ael.Forbid(ref.component("cnpg")) { reason = "Story dispatcher never imports database/sql or SQL drivers." }
    ]
}

ext.Module("web_ui") {
    parent = ref.component("ao_control")
    visibility = "internal"
    title = "Embedded Svelte SPA Handler"
    statement = "Pure stdlib go:embed static asset and SPA fallback HTTP handler serving the pruned workbench frontend under ao-control --role=control."
    runtime = "in_process_go_package"
    implements = [ref.interface("control_api")]
    forbids = [
        ael.Forbid(ref.component("cp_egress")) { reason = "Embedded UI handler never imports egress proxy internals." }
        ael.Forbid(ref.component("acp_gateway")) { reason = "Embedded UI handler never imports ACP gateway internals." }
        ael.Forbid(ref.component("romcp")) { reason = "Embedded UI handler never imports read-only MCP handlers." }
        ael.Forbid(ref.component("workstream_dispatch")) { reason = "Embedded UI handler never imports workstream dispatchers." }
        ael.Forbid(ref.component("channel_adapters")) { reason = "Embedded UI handler never imports external chat adapters." }
        ael.Forbid(ref.component("attempt_tokens")) { reason = "Embedded UI handler never imports attempt token services." }
        ael.Forbid(ref.component("bundle_store")) { reason = "Embedded UI handler never imports bundle storage." }
        ael.Forbid(ref.component("story_dispatcher")) { reason = "Embedded UI handler never imports story dispatchers." }
        ael.Forbid(ref.component("cnpg")) { reason = "Embedded UI handler never imports database/sql or SQL drivers." }
    ]
}
ext.Module("cp_egress") {
    parent = ref.component("ao_control")
    visibility = "internal"
    title = "Egress Gate & LLM Metering Module"
    statement = "Sandbox CONNECT allowlist, LLM TLS-MITM metering, quotas, and OTLP telemetry chained in front of unmodified nono under --role=egress."
    runtime = "in_process_go_package"
    implements = [ref.interface("egress_proxy")]
    preserves = [
        ref.invariant("egress_fail_closed_through_nono"),
        ref.invariant("tenant_scoped_provider_routing_and_credentials"),
        ref.invariant("write_to_effect_control_plane_wiring"),
    ]
    uses = [
        ael.Use(ref.component("pkg_httpx")) { purpose = "Enforce post-DNS SSRF IP filtering, redirect rejection, and TLS 1.2+ on direct LLM, OAuth, and SigV4 outbound transports." }
        ael.Use(ref.component("pkg_secret")) { purpose = "Hold egress control tokens, nono credentials, SigV4 keys, and OAuth refresh/access tokens in self-redacting secret.Secret values." }
        ael.Use(ref.component("billing")) { purpose = "Share canonical billing modes, pricing, usage DTOs, and subscription quota calibration." }
        ael.Use(ref.component("attempt_tokens")) { via = [ref.interface("control_api")], purpose = "Introspect attempt tokens and hydrate scoped ForgeTokens on demand." }
        ael.Use(ref.component("workclass_policy")) { purpose = "Apply workclass egress and quota policy." }
        ael.Use(ref.component("nono")) { via = [ref.interface("nono_proxy")], purpose = "Delegate credential injection to unmodified upstream nono." }
        ael.Use(ref.component("openobserve")) { purpose = "Emit OTLP token usage and egress audit events." }
    ]
    forbids = [
        ael.Forbid(ref.component("acp_gateway")) { reason = "Egress proxy stays decoupled from ACP provider gateway." }
        ael.Forbid(ref.component("channel_adapters")) { reason = "Egress proxy never imports external chat adapters." }
        ael.Forbid(ref.component("web_ui")) { reason = "Egress proxy never imports embedded SPA handlers." }
        ael.Forbid(ref.component("api_store_tenant")) { reason = "Isolated egress role never imports tenant SQL persistence (Invariant 11)." }
        ael.Forbid(ref.component("api_store_system")) { reason = "Isolated egress role never imports system SQL persistence (Invariant 11)." }
        ael.Forbid(ref.component("api_http")) { reason = "Isolated egress role never imports control HTTP/UI handlers (Invariant 11)." }
        ael.Forbid(ref.component("hatchet")) { reason = "Isolated egress role never connects directly to the durable orchestrator (Invariant 11)." }
        ael.Forbid(ref.component("cnpg")) { reason = "Isolated egress role never imports database/sql or SQL drivers (Invariant 11)." }
    ]
}

ext.Module("acp_gateway") {
    parent = ref.component("ao_control")
    visibility = "internal"
    title = "ACP Provider Router & Sandbox Tunnel"
    statement = "Centralized LLM/ACP provider catalog, circuit breaker, and reverse tunnel broker for sandboxed agents."
    runtime = "in_process_go_package"
    implements = [ref.interface("acp_tunnel")]
    preserves = [
        ref.invariant("tenant_scoped_provider_routing_and_credentials"),
        ref.invariant("write_to_effect_control_plane_wiring"),
    ]
    uses = [
        ael.Use(ref.component("pkg_httpx")) { purpose = "Enforce post-DNS SSRF IP filtering, host allowlists, redirect rejection, and hardened HTTP server defaults on external MCP relay and CONNECT proxy." }
        ael.Use(ref.component("pkg_secret")) { purpose = "Hold ACP gateway control, egress, and OpenBao tokens in self-redacting secret.Secret values." }
        ael.Use(ref.component("billing")) { purpose = "Share canonical billing modes, pricing, usage DTOs, and subscription quota calibration without importing egress." }
        ael.Use(ref.component("attempt_tokens")) { via = [ref.interface("control_api")], purpose = "Introspect worker attempt tokens for sandbox tunnels." }
        ael.Use(ref.component("cp_egress")) { via = [ref.interface("egress_proxy")], purpose = "Route metered LLM traffic through egress." }
        ael.Use(ref.component("openobserve")) { purpose = "Emit ACP session latency and stop-cause telemetry." }
    ]
    forbids = [
        ael.Forbid(ref.component("workstream_dispatch")) { reason = "ACP gateway is pure session/provider transport, not a workstream dispatcher." }
        ael.Forbid(ref.component("romcp")) { reason = "ACP gateway never imports read-only observability MCPs." }
        ael.Forbid(ref.component("channel_adapters")) { reason = "ACP gateway never imports external chat adapters." }
        ael.Forbid(ref.component("web_ui")) { reason = "ACP gateway never imports embedded SPA handlers." }
        ael.Forbid(ref.component("api_store_tenant")) { reason = "Isolated ACP role never imports tenant SQL persistence (Invariant 11)." }
        ael.Forbid(ref.component("api_store_system")) { reason = "Isolated ACP role never imports system SQL persistence (Invariant 11)." }
        ael.Forbid(ref.component("api_http")) { reason = "Isolated ACP role never imports control HTTP/UI handlers (Invariant 11)." }
        ael.Forbid(ref.component("hatchet")) { reason = "Isolated ACP role never connects directly to the durable orchestrator (Invariant 11)." }
        ael.Forbid(ref.component("cnpg")) { reason = "Isolated ACP role never imports database/sql or SQL drivers (Invariant 11)." }
    ]
}

ext.Module("workstream_dispatch") {
    parent = ref.component("ao_control")
    visibility = "internal"
    title = "Workstream Dispatch & Alert Intake"
    statement = "Authenticates callers, evaluates workclass_policy fail-closed, and dispatches workstreams and alert events to Hatchet."
    runtime = "in_process_go_package"
    implements = [ref.interface("control_api")]
    preserves = [ref.invariant("workclass_fail_closed")]
    uses = [
        ael.Use(ref.component("pkg_secret")) { purpose = "Hold Hatchet bearer tokens in self-redacting secret.Secret values." }
        ael.Use(ref.component("workclass_policy")) { purpose = "Enforce fail-closed workclass admission before dispatching." }
        ael.Use(ref.component("cp_ports")) { purpose = "Depend on ports.Orchestrator contracts for workstream submission." }
        ael.Use(ref.component("cp_orchestrator")) { purpose = "Delegate Hatchet REST workflow submission and event emission to the canonical internal/orchestrator adapter." }
    ]
    forbids = [
        ael.Forbid(ref.component("acp_gateway")) { reason = "Workstream dispatcher stays decoupled from ACP gateway transport." }
        ael.Forbid(ref.component("channel_adapters")) { reason = "Core dispatch never depends on optional external chat adapters." }
        ael.Forbid(ref.component("web_ui")) { reason = "Workstream dispatcher never imports embedded SPA handlers." }
        ael.Forbid(ref.component("cnpg")) { reason = "Workstream dispatcher never imports database/sql or SQL drivers." }
    ]
}

ext.Module("romcp") {
    parent = ref.component("ao_control")
    visibility = "internal"
    title = "Read-Only Observability & Cluster MCP"
    statement = "Serves fail-closed read-only MCP tools (openobserve-ro, cluster-ro, factory-state) for stewards and agents."
    runtime = "in_process_go_package"
    uses = [
        ael.Use(ref.component("pkg_httpx")) { purpose = "Enforce post-DNS SSRF IP filtering, same-origin redirect guards, and TLS 1.2+ on read-only observability and cluster MCP transports." }
        ael.Use(ref.component("pkg_secret")) { purpose = "Hold read-only MCP upstream bearer credentials in self-redacting secret.Secret values and consolidate text scrubbing onto pkg/secret.Redactor." }
        ael.Use(ref.component("openobserve")) { purpose = "Execute bounded read-only telemetry queries." }
    ]
    forbids = [
        ael.Forbid(ref.component("cp_egress")) { reason = "Read-only MCP handlers never depend on egress proxy internals." }
        ael.Forbid(ref.component("acp_gateway")) { reason = "Read-only MCP handlers never depend on ACP gateway." }
        ael.Forbid(ref.component("workstream_dispatch")) { reason = "Read-only MCP handlers never dispatch workstreams." }
        ael.Forbid(ref.component("channel_adapters")) { reason = "Read-only MCP handlers never depend on optional chat adapters." }
        ael.Forbid(ref.component("web_ui")) { reason = "Read-only MCP handlers never import embedded SPA handlers." }
        ael.Forbid(ref.component("cnpg")) { reason = "Read-only MCP handlers never import database/sql or SQL drivers." }
    ]
}

ext.Module("channel_adapters") {
    parent = ref.component("ao_control")
    visibility = "internal"
    title = "Channel UI Adapters (Optional / Deferred)"
    statement = "Optional edge-only bidirectional chat adapters (Slack Socket Mode, Discord Gateway) deferred until chat users exist; communicates strictly through control_api."
    runtime = "optional_go_edge_binary"
    uses = [
        ael.Use(ref.component("external_chat")) { purpose = "Maintain outbound-initiated bidirectional Slack/Discord connections." }
        ael.Use(ref.component("workstream_dispatch")) { purpose = "Submit normalized channel requests via workstream dispatch." }
    ]
    forbids = [
        ael.Forbid(ref.component("cp_egress")) { reason = "Channel adapters never import sandbox egress proxy code." }
        ael.Forbid(ref.component("acp_gateway")) { reason = "Channel adapters never import ACP gateway internals." }
        ael.Forbid(ref.component("romcp")) { reason = "Channel adapters never import read-only MCP internals." }
        ael.Forbid(ref.component("web_ui")) { reason = "Channel adapters never import embedded SPA handlers." }
        ael.Forbid(ref.component("cnpg")) { reason = "Channel adapters never import database/sql or SQL drivers." }
    ]
}

ext.Module("ao_cli") {
    parent = ref.component("ao_control")
    visibility = "internal"
    title = "Standalone Go Operator CLI (ao)"
    statement = "Thin operator HTTP/SSE/WS/stdio CLI client (login, goal, inbox, spec-prs, usage, approve/reject, attach, session, auth, acp-proxy, mcp-serve, telemetry-proxy, doctor, config) reading declarative defaults from $XDG_CONFIG_HOME/ao/config.yml and talking strictly to control_api and OIDC IdP over the wire."
    runtime = "go_cli"
    preserves = [ref.invariant("always_multitenant_single_config_plane")]
    uses = [
        ael.Use(ref.component("pkg_secret")) { purpose = "Use canonical secret redaction placeholders when formatting or logging CLI credentials." }
        ael.Use(ref.component("idp")) { purpose = "Authenticate human operators via RFC 8628 OIDC Device Authorization Grant or PKCE." }
    ]
    forbids = [
        ael.Forbid(ref.component("cp_egress")) { reason = "CLI is a thin wire client and never imports egress proxy internals." }
        ael.Forbid(ref.component("acp_gateway")) { reason = "CLI is a thin wire client and never imports ACP gateway internals." }
        ael.Forbid(ref.component("romcp")) { reason = "CLI is a thin wire client and never imports read-only observability MCP server internals." }
        ael.Forbid(ref.component("workstream_dispatch")) { reason = "CLI is a thin wire client and never imports workstream dispatch internals." }
        ael.Forbid(ref.component("channel_adapters")) { reason = "CLI is a thin wire client and never imports chat adapter internals." }
        ael.Forbid(ref.component("attempt_tokens")) { reason = "CLI is a thin wire client and never imports attempt token internals." }
        ael.Forbid(ref.component("bundle_store")) { reason = "CLI is a thin wire client and never imports bundle storage internals." }
        ael.Forbid(ref.component("story_dispatcher")) { reason = "CLI is a thin wire client and never imports story dispatcher internals." }
        ael.Forbid(ref.component("cnpg")) { reason = "CLI never connects directly to PostgreSQL." }
        ael.Forbid(ref.component("hatchet")) { reason = "CLI never connects directly to Hatchet." }
    ]
}

ext.Module("ao_admin") {
    parent = ref.component("ao_control")
    visibility = "internal"
    title = "Pre-HTTP Server Admin Commands (ao-control install)"
    statement = "Transport-free in-process server administration commands (`ao-control install`, bootstrap verification) wired directly to injectable api_service and api_store_system with zero net/http or api_http coupling."
    runtime = "in_process_go_package"
    preserves = [
        ref.invariant("injectable_core_services"),
        ref.invariant("always_multitenant_single_config_plane"),
    ]
    uses = [
        ael.Use(ref.component("api_domain")) { purpose = "Validate canonical Tenant, TenantID, Role, and TenantMembership types." }
        ael.Use(ref.component("api_service")) { purpose = "Invoke DI-injectable TenantService in-process for pre-HTTP superadmin installation and bootstrap checks." }
        ael.Use(ref.component("api_store_system")) { purpose = "Open CNPG PostgreSQL or SQLite store and apply embedded migrations before HTTP starts." }
    ]
    forbids = [
        ael.Forbid(ref.component("api_http")) { reason = "Pre-HTTP admin commands never depend on HTTP transport controllers." }
        ael.Forbid(ref.component("cp_egress")) { reason = "Pre-HTTP admin commands never import egress proxy internals." }
        ael.Forbid(ref.component("acp_gateway")) { reason = "Pre-HTTP admin commands never import ACP gateway internals." }
        ael.Forbid(ref.component("romcp")) { reason = "Pre-HTTP admin commands never import read-only observability MCP handlers." }
        ael.Forbid(ref.component("workstream_dispatch")) { reason = "Pre-HTTP admin commands never import workstream dispatchers." }
        ael.Forbid(ref.component("channel_adapters")) { reason = "Pre-HTTP admin commands never import optional chat adapters." }
        ael.Forbid(ref.component("web_ui")) { reason = "Pre-HTTP admin commands never import embedded SPA handlers." }
        ael.Forbid(ref.component("cnpg")) { reason = "Pre-HTTP admin commands persist strictly through api_store_system/api_service, never database/sql or SQL drivers." }
    ]
}

ext.Module("ao_control_cli") {
    parent = ref.component("ao_control")
    visibility = "internal"
    title = "Unified Control-Plane Binary (ao-control)"
    statement = "Modular-monolith composition binary uniting control (:8793), pure egress (:7691), and ACP gateway (:7692) roles via --role=all|control|egress|acp, with in-process pre-HTTP server admin commands (install, migrate, probe) and egress.CredentialCommand fast-paths."
    runtime = "go_binary"
    preserves = [
        ref.invariant("injectable_core_services"),
        ref.invariant("always_multitenant_single_config_plane"),
    ]
    implements = [
        ref.interface("control_api"),
        ref.interface("egress_proxy"),
        ref.interface("acp_tunnel"),
    ]
    uses = [
        ael.Use(ref.component("pkg_httpx")) { purpose = "Construct hardened control, egress, and ACP HTTP listeners with IdleTimeout and MaxHeaderBytes." }
        ael.Use(ref.component("pkg_secret")) { purpose = "Hold ao-control secrets and tokens in self-redacting secret.Secret values across role wiring." }
        ael.Use(ref.component("api_domain")) { purpose = "Compose canonical domain types and RBAC role definitions across control-plane handlers and adapters." }
        ael.Use(ref.component("api_service")) { purpose = "Compose injectable core domain services across HTTP controllers and in-process admin commands." }
        ael.Use(ref.component("ao_admin")) { purpose = "Dispatch pre-HTTP `ao-control install` and verify platform-admin bootstrap before serving HTTP." }
        ael.Use(ref.component("api_store_system")) { purpose = "Open CNPG Postgres or SQLite store, run embedded migrations, and expose System/Read/WithTx/Ping/TryAdvisoryLock in control/all roles." }
        ael.Use(ref.component("api_store_tenant")) { purpose = "Run tenant-scoped PlanSyncer and repositories in control/all roles." }
        ael.Use(ref.component("api_http")) { purpose = "Mount auth, work ledger, forge sync, projects graph, remote tasks, ao, egress, MCP, interactive sessions, provider auth, and ACP WebSocket routes." }
        ael.Use(ref.component("cp_egress")) { purpose = "Run pure egress gate and credential helper fast-path in egress/all roles." }
        ael.Use(ref.component("acp_gateway")) { purpose = "Run ACP provider gateway in acp/all roles." }
        ael.Use(ref.component("romcp")) { purpose = "Mount read-only observability, cluster, and factory-state MCP servers in control/all roles." }
        ael.Use(ref.component("workstream_dispatch")) { purpose = "Mount /v1/events/intake and /mcp/workstream wired to durable tenant-scoped HITL approvals in control/all roles." }
        ael.Use(ref.component("attempt_tokens")) { purpose = "Mount /api/v1/tokens/* attempt token service and wire in-process egress introspection in all role." }
        ael.Use(ref.component("bundle_store")) { purpose = "Mount /api/v1/bundles/* and /api/v1/checkpoints/* storage handlers in control/all roles." }
        ael.Use(ref.component("ci_rehearsal")) { purpose = "Mount /api/v1/ci/rehearse trigger and optional outbound PR poller in control/all roles." }
        ael.Use(ref.component("story_dispatcher")) { purpose = "Mount /api/v1/dispatcher/* RBAC-approved story dispatcher in control/all roles." }
        ael.Use(ref.component("files_policy")) { purpose = "Load files-policy.json and wire workspace binding validation and WebDAV capability grants." }
        ael.Use(ref.component("web_ui")) { purpose = "Serve embedded pruned Svelte SPA fallback handler at / in control/all roles." }
        ael.Use(ref.component("billing")) { purpose = "Share canonical billing types across egress and ACP in-process adapters." }
        ael.Use(ref.component("workclass_policy")) { purpose = "Load canonical workclasses.json overlay fail-closed across control and egress roles." }
        ael.Use(ref.component("openspec")) { purpose = "Support declarative spec-store validation and PlanSync import." }
        ael.Use(ref.component("cnpg")) { purpose = "Connect control/all roles to CNPG PostgreSQL via api_store_system and api_store_tenant." }
        ael.Use(ref.component("hatchet")) { via = [ref.interface("hatchet_grpc")], purpose = "Connect control/all roles to Hatchet workflow dispatch and interactive leases." }
        ael.Use(ref.component("nono")) { via = [ref.interface("nono_proxy")], purpose = "Chain egress/all roles strictly through unmodified upstream nono." }
        ael.Use(ref.component("openobserve")) { purpose = "Configure OTLP telemetry export and read-only OpenObserve MCP endpoints." }
        ael.Use(ref.component("idp")) { purpose = "Configure Authentik forward-auth and OIDC PKCE/JWKS/Device-Flow authentication." }
    ]
    forbids = [
        ael.Forbid(ref.component("channel_adapters")) { reason = "Core ao-control binary never depends on optional external chat adapters." }
    ]
}

# ============================================================================
# Bindings for control-plane/
# ============================================================================

impl.Bind(ref.component("billing")) {
    owns = [impl.glob("control-plane/internal/billing/*.go")]
}

impl.Bind(ref.component("api_domain")) {
    owns = [impl.glob("control-plane/internal/api/domain/*.go")]
}

impl.Bind(ref.component("api_store_tenant")) {
    owns = [
        impl.glob("control-plane/internal/api/store/tenant/*.go"),
        impl.glob("control-plane/internal/api/store/migrations/postgres/*.sql"),
        impl.glob("control-plane/internal/api/store/migrations/sqlite/*.sql"),
    ]
    code = [
        impl.symbol("DBTX", file="control-plane/internal/api/store/tenant/repos.go"),
    ]
}

impl.Bind(ref.component("api_store_system")) {
    owns = [
        impl.glob("control-plane/internal/api/store/*.go"),
        impl.glob("control-plane/internal/api/store/system/*.go"),
    ]
    code = [
        impl.symbol("DBTX", file="control-plane/internal/api/store/system/repos.go"),
        impl.symbol("Store::WithTx", file="control-plane/internal/api/store/store.go"),
    ]
}

impl.Bind(ref.component("cp_ports")) {
    owns = [impl.glob("control-plane/internal/ports/*.go")]
}

impl.Bind(ref.component("cp_forge")) {
    owns = [impl.glob("control-plane/internal/forge/*.go")]
}

impl.Bind(ref.component("cp_orchestrator")) {
    owns = [impl.glob("control-plane/internal/orchestrator/*.go")]
}

impl.Bind(ref.component("api_service")) {
    owns = [impl.glob("control-plane/internal/api/service/*.go")]
    code = [
        impl.symbol("NewTenantService", file="control-plane/internal/api/service/tenant_service.go"),
        impl.symbol("NewCatalogService", file="control-plane/internal/api/service/catalog_service.go"),
        impl.symbol("NewOnboardingService", file="control-plane/internal/api/service/onboarding_service.go"),
    ]
}

impl.Bind(ref.component("api_http")) {
    owns = [impl.glob("control-plane/internal/api/http/*.go")]
}

impl.Bind(ref.component("attempt_tokens")) {
    owns = [impl.glob("control-plane/internal/tokens/*.go")]
}

impl.Bind(ref.component("bundle_store")) {
    owns = [impl.glob("control-plane/internal/bundles/*.go")]
}

impl.Bind(ref.component("ci_rehearsal")) {
    owns = [impl.glob("control-plane/internal/cirehearsal/*.go")]
}

impl.Bind(ref.component("files_policy")) {
    owns = [impl.glob("control-plane/internal/filespolicy/*.go")]
}

impl.Bind(ref.component("story_dispatcher")) {
    owns = [impl.glob("control-plane/internal/dispatcher/*.go")]
}

impl.Bind(ref.component("web_ui")) {
    owns = [
        impl.glob("control-plane/internal/web_ui/*.go"),
        impl.glob("workbench/Makefile"),
        impl.glob("workbench/frontend/*.js"),
        impl.glob("workbench/frontend/*.ts"),
        impl.glob("workbench/frontend/src/*.ts"),
        impl.glob("workbench/frontend/src/*.svelte"),
        impl.glob("workbench/frontend/src/components/*.svelte"),
        impl.glob("workbench/frontend/src/lib/*.ts"),
        impl.glob("workbench/frontend/tests/*.ts"),
        impl.glob("workbench/frontend/tests/*.svelte"),
    ]
}

impl.Bind(ref.component("cp_egress")) {
    owns = [
        impl.glob("control-plane/internal/egress/*.go"),
    ]
}

impl.Bind(ref.component("acp_gateway")) {
    owns = [
        impl.glob("control-plane/internal/acpgateway/*.go"),
        impl.glob("control-plane/internal/acpclient/*.go"),
    ]
    code = [impl.symbol("Gateway::ServeHTTP", file="control-plane/internal/acpgateway/gateway.go")]
}

impl.Bind(ref.component("workstream_dispatch")) {
    owns = [impl.glob("control-plane/internal/workstream/*.go")]
}

impl.Bind(ref.component("authtest")) {
    owns = [impl.glob("control-plane/internal/authtest/*.go")]
}

impl.Bind(ref.component("romcp")) {
    owns = [impl.glob("control-plane/internal/romcp/*.go")]
}

impl.Bind(ref.component("ao_cli")) {
    owns = [
        impl.glob("control-plane/cmd/ao/*.go"),
        impl.glob("control-plane/internal/aocli/*.go"),
        impl.glob("control-plane/internal/e2e/*.go"),
    ]
}

impl.Bind(ref.component("ao_admin")) {
    owns = [impl.glob("control-plane/internal/admin/*.go")]
    code = [
        impl.symbol("RunInstall", file="control-plane/internal/admin/install.go"),
        impl.symbol("VerifyBootstrapped", file="control-plane/internal/admin/install.go"),
    ]
}

impl.Bind(ref.component("ao_control_cli")) {
    owns = [
        impl.glob("control-plane/Makefile"),
        impl.glob("control-plane/pin-images.sh"),
        impl.glob("control-plane/images/ao-*.Dockerfile"),
        impl.glob("control-plane/cmd/ao-control/*.go"),
    ]
}

# ============================================================================
# Security Pack Trust Boundaries & Primary R3/R4 Control-Plane Operations
# ============================================================================

security.Label(ref.component("api_store_tenant")) { privilege = "privileged" }
security.Label(ref.component("api_store_system")) { privilege = "privileged" }
security.Label(ref.component("attempt_tokens")) { privilege = "privileged" }
security.Label(ref.component("cp_egress")) { privilege = "privileged" }
security.Label(ref.component("api_http")) { privilege = "internal" }
security.Label(ref.component("api_service")) { privilege = "internal" }
security.Label(ref.component("api_domain")) { privilege = "internal" }
security.Label(ref.component("files_policy")) { privilege = "internal" }
security.Label(ref.component("story_dispatcher")) { privilege = "internal" }
security.Label(ref.component("acp_gateway")) { privilege = "internal" }

ael.Operation(ref.component("api_service"), "resolve_membership_context") {
    title = "Resolve Verified Principal Tenant Membership"
    statement = "Resolves verified tenant membership and active roles via AuthMembershipService before tenant-scoped persistence transactions execute."
    calls = [ref.component("api_store_tenant").operation("with_tx")]
    preserves = [
        ref.invariant("injectable_core_services"),
        ref.invariant("tenant_data_isolation"),
    ]
}

ael.Operation(ref.component("api_service"), "record_approval_decision") {
    title = "Orchestrate Tenant-Scoped RBAC Approval Decision"
    statement = "Validates RBAC approval domain invariants in StoryService, GoalGateService, and GovernanceService and delegates atomic persistence to api_store_tenant."
    calls = [ref.component("api_store_tenant").operation("persist_approval_decision")]
    preserves = [
        ref.invariant("injectable_core_services"),
        ref.invariant("rbac_approvals_authoritative"),
        ref.invariant("tenant_data_isolation"),
    ]
}

ael.Operation(ref.component("api_store_tenant"), "persist_approval_decision") {
    title = "Persist Tenant-Scoped RBAC Approval & Audit Record"
    statement = "Atomically updates tenant-scoped story/HITL approval state and appends an immutable RBAC approval_audit record inside Store.WithTx."
    writes = [ref.component("api_store_tenant").state("tenant_ledger")]
    preserves = [
        ref.invariant("rbac_approvals_authoritative"),
        ref.invariant("tenant_data_isolation"),
    ]
}

ael.Operation(ref.component("api_store_tenant"), "with_tx") {
    title = "Execute Tenant-Scoped Unit-of-Work Transaction"
    statement = "Validates non-empty domain.TenantID, binds transaction-local app.tenant_id for Postgres FORCE ROW LEVEL SECURITY, and executes per-entity repositories on a shared DBTX."
    writes = [ref.component("api_store_tenant").state("tenant_ledger")]
    preserves = [ref.invariant("tenant_data_isolation")]
}

ael.Operation(ref.component("attempt_tokens"), "mint_attempt_token") {
    title = "Mint Scoped Per-Attempt Worker & Forge Token"
    statement = "Mints a short-lived scoped attempt token and forge grant only after dispatcher pre-execute approval and WorkClass admission succeed."
    preserves = [ref.invariant("rbac_approvals_authoritative")]
}

ael.Operation(ref.component("api_http"), "authenticate_request") {
    title = "Authenticate Principal & Enforce RBAC Middleware"
    statement = "Authenticates untrusted HTTP ingress via Authentik forward-auth, OIDC PKCE/JWKS, local scrypt sessions, or operator bearer tokens and enforces fail-closed RBAC role gates."
    interface = ref.interface("control_api")
    calls = [
        ref.component("api_http").operation("handle_story_decision"),
        ref.component("api_http").operation("handle_gate_decision"),
        ref.component("api_http").operation("handle_boundary_proposal_review"),
    ]
    preserves = [ref.invariant("rbac_approvals_authoritative")]
}

security.Label(ref.component("api_http").operation("authenticate_request")) {
    sanitizes = [ref.invariant("rbac_approvals_authoritative")]
}

impl.Bind(ref.component("api_http").operation("authenticate_request")) {
    code = [
        impl.symbol("Authenticator::Authenticate", file="control-plane/internal/api/http/auth.go"),
        impl.symbol("Authenticator::RequireApprover", file="control-plane/internal/api/http/auth.go"),
    ]
    verified_by = [impl.symbol("TestAuthentikForwardAuthAndUntrustedPeerSpoofing")]
}

ael.Operation(ref.component("api_http"), "resolve_tenant_context") {
    title = "Resolve Verified Tenant Context"
    statement = "Populates Principal.TenantID exclusively from verified OIDC/Authentik claims, tenant_memberships, or introspected tokens via AuthMembershipService, failing closed on empty TenantID."
    interface = ref.interface("control_api")
    calls = [ref.component("api_service").operation("resolve_membership_context")]
    preserves = [ref.invariant("tenant_data_isolation")]
}

security.Label(ref.component("api_http").operation("resolve_tenant_context")) {
    sanitizes = [ref.invariant("tenant_data_isolation")]
}

ael.Operation(ref.component("api_http"), "handle_story_decision") {
    title = "Handle RBAC Story Approval Decision"
    statement = "Validates approver RBAC, MFA, and CSRF on story approval requests and delegates append-only audit persistence to StoryService."
    calls = [ref.component("api_service").operation("record_approval_decision")]
    preserves = [ref.invariant("rbac_approvals_authoritative")]
}

impl.Bind(ref.component("api_http").operation("handle_story_decision")) {
    code = [impl.symbol("StoriesHandler::handleStoryDecision", file="control-plane/internal/api/http/stories.go")]
    verified_by = [
        impl.symbol("TestStories_CRUDAndRBACApprovalAudit"),
        impl.symbol("TestStories_ApproverMFARequiredAndCSRFEnforced"),
    ]
}

ael.Operation(ref.component("api_http"), "handle_gate_decision") {
    title = "Handle RBAC HITL Gate Approval Decision"
    statement = "Validates approver RBAC on HITL gate decisions and delegates dual audit persistence and durable gate settlement to GoalGateService."
    calls = [ref.component("api_service").operation("record_approval_decision")]
    preserves = [ref.invariant("rbac_approvals_authoritative")]
}

impl.Bind(ref.component("api_http").operation("handle_gate_decision")) {
    code = [impl.symbol("aoHandler::handleGateDecision", file="control-plane/internal/api/http/ao_routes.go")]
    verified_by = [impl.symbol("TestAOGateDecisionRBACDualAuditAndHITLSettle")]
}

ael.Operation(ref.component("cp_egress"), "enforce_connect_gate") {
    title = "Enforce Sandbox Egress Allowlist & Forward to Nono"
    statement = "Authenticates sandbox attempt tokens, enforces host allowlists fail-closed, meters LLM traffic, and forwards authorized traffic to unmodified nono."
    interface = ref.interface("egress_proxy")
    calls = [ref.component("nono").operation("inject_credentials")]
    preserves = [ref.invariant("egress_fail_closed_through_nono")]
}

security.Label(ref.component("cp_egress").operation("enforce_connect_gate")) {
    sanitizes = [ref.invariant("egress_fail_closed_through_nono")]
}

impl.Bind(ref.component("cp_egress").operation("enforce_connect_gate")) {
    code = [impl.symbol("Gate::ServeHTTP", file="control-plane/internal/egress/egress.go")]
    verified_by = [
        impl.symbol("TestHostNotAllowed"),
        impl.symbol("TestModelRequestThroughNono"),
    ]
}

ael.Operation(ref.component("cp_egress"), "apply_budget_override") {
    title = "Apply Egress Budget & Quota Override"
    statement = "Applies authenticated quota/budget overrides within WorkClass ceilings on the egress gate."
    preserves = [ref.invariant("egress_fail_closed_through_nono")]
}

impl.Bind(ref.component("cp_egress").operation("apply_budget_override")) {
    code = [impl.symbol("Gate::ApplyBudgetOverride", file="control-plane/internal/egress/egress.go")]
    verified_by = [impl.symbol("TestWorkClassPolicyWiring")]
}

ael.Operation(ref.component("story_dispatcher"), "dispatch_story") {
    title = "Dispatch Ready Story to Durable Hatchet Workflow"
    statement = "Validates story lifecycle, routes through fail-closed pre-execute authorization, and dispatches ready stories to Hatchet."
    interface = ref.interface("control_api")
    calls = [ref.component("story_dispatcher").operation("authorize_pre_execute")]
    preserves = [
        ref.invariant("workclass_fail_closed"),
        ref.invariant("rbac_approvals_authoritative"),
    ]
}

impl.Bind(ref.component("story_dispatcher").operation("dispatch_story")) {
    code = [impl.symbol("Dispatcher::DispatchStory", file="control-plane/internal/dispatcher/dispatcher.go")]
    verified_by = [impl.symbol("TestDispatchStory_ApprovedStoryMintsTokenAndTriggersHatchet")]
}

ael.Operation(ref.component("story_dispatcher"), "authorize_pre_execute") {
    title = "Authorize Pre-Execute RBAC & WorkClass Gate"
    statement = "Verifies RBAC approval attestations and WorkClass pre-execute gates fail-closed before minting scoped per-attempt tokens."
    calls = [
        ref.component("workclass_policy").operation("evaluate_gate"),
        ref.component("attempt_tokens").operation("mint_attempt_token"),
    ]
    preserves = [
        ref.invariant("workclass_fail_closed"),
        ref.invariant("rbac_approvals_authoritative"),
    ]
}

security.Label(ref.component("story_dispatcher").operation("authorize_pre_execute")) {
    sanitizes = [
        ref.invariant("workclass_fail_closed"),
        ref.invariant("rbac_approvals_authoritative"),
    ]
}

impl.Bind(ref.component("story_dispatcher").operation("authorize_pre_execute")) {
    code = [impl.symbol("Dispatcher::authorizePreExecute", file="control-plane/internal/dispatcher/dispatcher.go")]
    verified_by = [
        impl.symbol("TestDispatchStory_ApprovalFailuresFailClosed"),
        impl.symbol("TestDispatchStory_ScopeUnknownWorkClassAndConcurrencyFailClosed"),
    ]
}

# ============================================================================
# Generic Two-Stage Boundary-Proposal Review Surface Contract (Stage 1 Design)
# ============================================================================

ael.Operation(ref.component("api_domain"), "validate_boundary_proposal") {
    title = "Validate & Extract Generic Boundary Proposal Review"
    statement = "Validates and extracts tool-agnostic Stage 1 boundary-proposal review records (PR URL, touched proposal paths, optional boundary_diff_summary, breaking_change, and waiting Stage 2 stories) with zero AEL runtime coupling."
    preserves = [ref.invariant("rbac_approvals_authoritative")]
}

impl.Bind(ref.component("api_domain").operation("validate_boundary_proposal")) {
    code = [
        impl.symbol("BoundaryProposalReview", file="control-plane/internal/api/domain/boundary_proposal.go"),
        impl.symbol("ValidateBoundaryProposalReview", file="control-plane/internal/api/domain/boundary_proposal.go"),
    ]
    verified_by = [impl.symbol("TestBoundaryProposalReviewContract")]
}

ael.Operation(ref.component("api_http"), "handle_boundary_proposal_review") {
    title = "Serve Generic Two-Stage Boundary Proposal Review Surface"
    statement = "Surfaces generic Stage 1 boundary proposals and waiting Stage 2 stories over authenticated control_api routes while enforcing RBAC approval custody via GovernanceService and preserving forge CODEOWNERS merge protection."
    calls = [
        ref.component("api_domain").operation("validate_boundary_proposal"),
        ref.component("api_service").operation("record_approval_decision"),
    ]
    preserves = [ref.invariant("rbac_approvals_authoritative")]
}

impl.Bind(ref.component("api_http").operation("handle_boundary_proposal_review")) {
    code = [
        impl.symbol("BoundaryProposalReviewDTO", file="control-plane/internal/api/http/boundary_proposals.go"),
        impl.symbol("BoundaryProposalReviewService", file="control-plane/internal/api/http/boundary_proposals.go"),
        impl.symbol("ToBoundaryProposalReviewDTO", file="control-plane/internal/api/http/boundary_proposals.go"),
    ]
    verified_by = [impl.symbol("TestBoundaryProposalReviewServiceContract")]
}

ael.Operation(ref.component("ao_cli"), "format_boundary_proposal_inbox") {
    title = "Format Generic Boundary Proposal Summary in ao inbox"
    statement = "Renders tool-agnostic Stage 1 boundary proposal summaries (breaking flag, touched path count, waiting Stage 2 stories, and PR review link) in ao inbox output."
}

impl.Bind(ref.component("ao_cli").operation("format_boundary_proposal_inbox")) {
    code = [impl.symbol("FormatBoundaryProposalSummary", file="control-plane/internal/aocli/boundary_proposals.go")]
    verified_by = [impl.symbol("TestFormatBoundaryProposalSummaryContract")]
}
