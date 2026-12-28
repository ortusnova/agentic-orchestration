import ael
import ael.ref
import ael.impl
import ext
import packs.security as security

# ============================================================================
# External Infrastructure & Boundaries
# ============================================================================

ael.Component("hatchet") {
    external = True
    title = "Hatchet"
    statement = "Single target durable orchestrator for all DAGs, crons, queues, retries, timeouts, and HITL waits."
    implements = [ref.interface("hatchet_grpc")]
}

ael.Component("pomerium") {
    external = True
    title = "Pomerium mTLS Door"
    statement = "Optional mTLS reverse proxy authenticating remote worker hosts and human operators in distributed deployments."
}

ael.Component("nono") {
    external = True
    title = "Nono Credential Vault"
    statement = "Unmodified upstream credential-injecting egress proxy behind control-plane egress."
    implements = [ref.interface("nono_proxy")]
}

ael.Component("cnpg") {
    external = True
    title = "PostgreSQL (CNPG)"
    statement = "Durable PostgreSQL storing runtime workstream/session state, Hatchet state, and optional org-context vectors."
}

ael.Component("openobserve") {
    external = True
    title = "OpenObserve"
    statement = "OTel logs, metrics, traces, and SRE alert firing."
}

ael.Component("external_chat") {
    external = True
    title = "External Chat Networks"
    statement = "External Slack/Discord APIs connected by optional channel_adapters."
}

ael.Component("idp") {
    external = True
    title = "Identity Provider (OIDC / Forward-Auth)"
    statement = "Authenticates human operators and supplies RBAC groups/roles and optional WebAuthn/MFA step-up (e.g., Authentik) to ao-control."
    implements = [ref.interface("identity_provider")]
}

ael.Component("forge_and_specs") {
    external = True
    title = "Forges & Optional Design Spec Repos"
    statement = "GitHub/Forgejo repositories enforcing branch protection and CODEOWNERS on code, architecture (.ael/), policy, prod pins, and optional versioned design specs (openspec/)."
}

# ============================================================================
# Cross-Boundary Interfaces
# ============================================================================

ael.Interface("control_api") {
    title = "Control-Plane HTTP, MCP & SSE API"
    statement = "Single authenticated API surface for workstream dispatch, interactive sessions, alert intake, read-only MCPs (romcp), embedded Svelte UI, and runtime state."
    mechanism = "api"
}

ael.Interface("egress_proxy") {
    title = "Sandbox Egress & LLM Metering Proxy"
    statement = "Authenticated CONNECT and LLM TLS-MITM proxy enforcing egress allowlists, token budgets, and OTLP telemetry."
    mechanism = "wire"
    preserves = [ref.invariant("egress_fail_closed_through_nono")]
}

ael.Interface("acp_tunnel") {
    title = "ACP Provider & Sandbox Tunnel"
    statement = "Centralized LLM/ACP provider router, circuit breaker, and outbound reverse tunnel for sandboxes."
    mechanism = "wire"
}

ael.Interface("hatchet_grpc") {
    title = "Hatchet v1 gRPC & Trigger API"
    statement = "Durable workflow trigger and worker step execution protocol."
    mechanism = "wire"
}

ael.Interface("nono_proxy") {
    title = "Nono Secret-Injection Proxy"
    statement = "Upstream nono proxy injecting forge and provider credentials outside sandboxes."
    mechanism = "wire"
}

ael.Interface("org_context_mcp") {
    title = "Org Context Retrieval MCP"
    statement = "Optional hybrid FTS + pgvector knowledge search MCP interface."
    mechanism = "api"
}

ael.Interface("identity_provider") {
    title = "Identity & Access Provider Contract"
    statement = "Pluggable OIDC, forward-auth, and mTLS authentication interface decoupling Control Plane identity resolution from any specific IdP implementation."
    mechanism = "api"
    preserves = [ref.invariant("rbac_approvals_authoritative")]
}

ael.Interface("compute_fabric") {
    title = "Compute Fabric Job & Cache Interface"
    statement = "Least-privilege job execution, capability advertisement, and tiered artifact cache interface separating pure compute execution from domain Deliverable Adapters."
    mechanism = "api"
    preserves = [ref.invariant("worker_capability_admission")]
}

ael.Interface("sandbox_runtime") {
    title = "Pluggable Sandbox Runtime Interface"
    statement = "Ephemeral isolated execution runtime contract (smolvm microVMs, gVisor k8s-sandbox, or future backends) with zero credentials and validated workspace mounts."
    mechanism = "api"
}

ael.Interface("sandbox_factory_target") {
    title = "Sandbox Factory Build Target Interface"
    statement = "Offline image-compiler target contract allowing smol-builder to target reproducible sandbox rootfs images across pluggable sandbox backends."
    mechanism = "api"
}

ael.Interface("forge_provider") {
    title = "Git Forge Provider & Webhook Interface"
    statement = "Vendor-neutral Git forge client and fail-closed webhook verifier contract supporting GitHub, Forgejo, or custom forges."
    mechanism = "api"
}

# ============================================================================
# Top-Level Deployables & Shared Libraries (ext.Deployable / ext.Library)
# ============================================================================

ext.Deployable("ao_control") {
    title = "AO Control Plane (Go)"
    statement = "Single lean modular-monolith Go control plane uniting RBAC API, work/approval ledger, romcp, ACP gateway, workclass policy, embedded Svelte UI, and egress metering, with optional --role=all|control|egress|acp isolation."
    placement = "control_plane"
    binary = "ao-control"
    roles = ["all", "control", "egress", "acp"]
    runtime = "go_single_binary"
    preserves = [
        ref.invariant("rbac_approvals_authoritative"),
        ref.invariant("worker_capability_admission"),
        ref.invariant("tenant_data_isolation"),
    ]
    implements = [
        ref.interface("control_api"),
        ref.interface("egress_proxy"),
        ref.interface("acp_tunnel"),
    ]
    uses = [
        ael.Use(ref.component("pkg_httpx")) { purpose = "Enforce post-DNS SSRF IP filtering, redirect controls, TLS 1.2+, and hardened HTTP server/JSON decoding across control-plane modules." }
        ael.Use(ref.component("pkg_secret")) { purpose = "Hold credentials in self-redacting secret.Secret values and consolidate text scrubbing onto pkg/secret.Redactor across control-plane modules." }
        ael.Use(ref.component("workclass_policy")) { purpose = "Evaluate canonical WorkClass admission, budget, and protected_paths policies fail-closed." }
        ael.Use(ref.component("openspec")) { purpose = "Validate and import optional Git-versioned OpenSpec plans, breakdowns, and story DAGs." }
        ael.Use(ref.component("idp")) { purpose = "Authenticate human principals, enforce RBAC roles (operator/planner/approver), and support optional MFA step-up." }
        ael.Use(ref.component("hatchet")) { via = [ref.interface("hatchet_grpc")], purpose = "Trigger and manage durable Hatchet workflows." }
        ael.Use(ref.component("cnpg")) { purpose = "Persist authoritative workstreams, stories, RBAC approval audit logs, sessions, and deliveries." }
        ael.Use(ref.component("nono")) { via = [ref.interface("nono_proxy")], purpose = "Delegate credential injection exclusively from the egress module." }
        ael.Use(ref.component("openobserve")) { purpose = "Export OTLP telemetry and query alerts/metrics via romcp." }
        ael.Use(ref.component("forge_and_specs")) { purpose = "Import optional OpenSpec specs/DAGs and sync PR delivery state." }
    ]
    forbids = [
        ael.Forbid(ref.component("worker_daemon")) {
            reason = "Control plane communicates with execution workers strictly via Hatchet and wire protocols."
        }
        ael.Forbid(ref.component("acp_broker")) {
            reason = "Control plane never imports in-sandbox acp-broker Go packages."
        }
        ael.Forbid(ref.component("smol_builder")) {
            reason = "Control plane never imports build-time smol-builder packages."
        }
    ]
}

ext.Deployable("worker_daemon") {
    title = "Unified Worker Daemon (Go)"
    statement = "Single capability-advertising Go worker binary deployed across any worker inventory (bare-metal/VM hosts and in-cluster gVisor pools)."
    placement = "worker_host"
    binary = "worker-daemon"
    runtime = "go_single_binary"
    implements = [ref.interface("compute_fabric")]
    preserves = [ref.invariant("worker_capability_admission")]
    uses = [
        ael.Use(ref.component("pkg_secret")) { purpose = "Hold credentials in self-redacting secret.Secret values and scrub diagnostics with the shared Redactor." }
        ael.Use(ref.component("workclass_policy")) { purpose = "Enforce canonical WorkClass gates, security boundaries, and protected_paths fail-closed across adapters and stewards." }
        ael.Use(ref.component("pomerium")) { purpose = "Authenticate outbound mTLS connections from remote worker hosts." }
        ael.Use(ref.component("hatchet")) { via = [ref.interface("hatchet_grpc")], purpose = "Register capabilities/packs/baselines and execute durable workflow steps." }
        ael.Use(ref.component("ao_control")) {
            via = [ref.interface("control_api"), ref.interface("egress_proxy"), ref.interface("acp_tunnel")]
            purpose = "Route sandbox egress, ACP tunnels, and romcp/spawn calls to ao-control."
        }
        ael.Use(ref.component("org_context")) { via = [ref.interface("org_context_mcp")], purpose = "Optional agent knowledge retrieval when enabled." }
        ael.Use(ref.component("forge_and_specs")) { purpose = "Clone repositories and push branches/PRs strictly via egress (no local signed-decision verification)." }
    ]
    forbids = [
        ael.Forbid(ref.component("nono")) {
            reason = "Workers never bypass egress or hold direct nono credentials."
        }
        ael.Forbid(ref.component("cnpg")) {
            reason = "Untrusted execution workers never connect directly to PostgreSQL."
        }
        ael.Forbid(ref.component("acp_broker")) {
            reason = "worker-daemon launches acp-broker as a separate in-sandbox binary, never imports it."
        }
        ael.Forbid(ref.component("smol_builder")) {
            reason = "worker-daemon consumes built images, never imports smol-builder packages."
        }
    ]
}

ext.Deployable("acp_broker") {
    title = "ACP Broker (Go)"
    statement = "Tiny static Go binary running inside each sandbox to multiplex ACP agent stdio and persist canonical transcripts."
    placement = "in_sandbox"
    binary = "acp-broker"
    runtime = "go_static_binary"
    uses = [
        ael.Use(ref.component("pkg_secret")) { purpose = "Hold tokens in self-redacting secret.Secret values and scrub logs/transcripts/OTLP spans with the shared Redactor." }
    ]
    forbids = [
        ael.Forbid(ref.component("ao_control")) { reason = "In-sandbox broker never imports control-plane packages." }
        ael.Forbid(ref.component("worker_daemon")) { reason = "In-sandbox broker never imports host worker-daemon packages." }
        ael.Forbid(ref.component("hatchet")) { reason = "In-sandbox broker has zero orchestrator coupling." }
        ael.Forbid(ref.component("cnpg")) { reason = "In-sandbox broker never accesses cluster databases." }
    ]
}

ext.Deployable("smol_builder") {
    title = "Smol Builder (Go)"
    statement = "Build-time Go CLI constructing reproducible microVM rootfs images and pack layers."
    placement = "build_tool"
    binary = "smol-builder"
    runtime = "go_cli"
    implements = [ref.interface("sandbox_factory_target")]
    uses = [
        ael.Use(ref.component("pkg_secret")) { purpose = "Hold upstream API tokens in self-redacting secret.Secret values." }
    ]
    forbids = [
        ael.Forbid(ref.component("ao_control")) { reason = "Build tool never imports control-plane packages." }
        ael.Forbid(ref.component("worker_daemon")) { reason = "Build tool never imports worker-daemon packages." }
    ]
}

ext.Library("pkg_httpx") {
    title = "Hardened HTTP Client, Server & JSON Library (Go pkg/httpx)"
    statement = "Pure Go stdlib library enforcing post-DNS SSRF IP filtering, explicit redirect policies, TLS 1.2+ defaults, hardened http.Server constructors, and bounded JSON decoding."
    runtime = "go_library"
    forbids = [
        ael.Forbid(ref.component("ao_control")) { reason = "pkg/httpx is a pure leaf library and never imports control-plane packages." }
        ael.Forbid(ref.component("worker_daemon")) { reason = "pkg/httpx is a pure leaf library and never imports worker-daemon packages." }
        ael.Forbid(ref.component("org_context")) { reason = "pkg/httpx has zero coupling to optional org-context." }
        ael.Forbid(ref.component("hatchet")) { reason = "pkg/httpx is pure HTTP stdlib hardening with no orchestrator coupling." }
    ]
}

ext.Library("pkg_secret") {
    title = "Self-Redacting Secret & Redactor Library (Go pkg/secret)"
    statement = "Pure Go stdlib library providing self-redacting Secret wrappers (slog.LogValuer/Stringer/Marshaler) and a thread-safe Redactor combining literal and canonical pattern scrubbing."
    runtime = "go_library"
    forbids = [
        ael.Forbid(ref.component("ao_control")) { reason = "pkg/secret is a pure leaf library and never imports control-plane packages." }
        ael.Forbid(ref.component("worker_daemon")) { reason = "pkg/secret is a pure leaf library and never imports worker-daemon packages." }
        ael.Forbid(ref.component("org_context")) { reason = "pkg/secret has zero coupling to optional org-context." }
        ael.Forbid(ref.component("hatchet")) { reason = "pkg/secret is pure stdlib secret handling with no orchestrator coupling." }
    ]
}

ext.Library("openspec") {
    title = "OpenSpec Spec & DAG Parser (Go pkg/openspec)"
    statement = "Slim pure-Go OpenSpec YAML, Draft 2020-12 schema, markdown delta-spec, and DAG parser/validator shared by ao-control and CLI tools (zero Node.js, zero SSH-walk crypto, zero forge HTTP scraping)."
    runtime = "go_library"
    uses = [
        ael.Use(ref.component("forge_and_specs")) { purpose = "Parse and validate optional Git-versioned OpenSpec plans, breakdowns, delta specs, tasks, and goals." }
    ]
    forbids = [
        ael.Forbid(ref.component("ao_control")) { reason = "pkg/openspec is a pure leaf library and never imports control-plane packages." }
        ael.Forbid(ref.component("worker_daemon")) { reason = "pkg/openspec is a pure leaf library and never imports worker-daemon packages." }
        ael.Forbid(ref.component("org_context")) { reason = "pkg/openspec has zero coupling to optional org-context." }
        ael.Forbid(ref.component("hatchet")) { reason = "pkg/openspec is pure spec/DAG parsing logic with no orchestrator coupling." }
    ]
}

ext.Library("workclass_policy") {
    title = "WorkClass Policy Library (Canonical Go pkg/workclass)"
    statement = "Single canonical Go module implementing the unified workclasses.json schema, embedded presets, overlay loader, fail-closed case-insensitive union protected_paths boundaries, and deterministic policy evaluator."
    runtime = "go_library"
    preserves = [ref.invariant("workclass_fail_closed")]
    forbids = [
        ael.Forbid(ref.component("ao_control")) { reason = "Policy library is a pure leaf module and never imports control-plane packages." }
        ael.Forbid(ref.component("worker_daemon")) { reason = "Policy library is a pure leaf module and never imports worker-daemon packages." }
        ael.Forbid(ref.component("org_context")) { reason = "Policy library has zero coupling to optional org-context." }
        ael.Forbid(ref.component("hatchet")) { reason = "Policy library is pure policy logic with no orchestrator coupling." }
    ]
}

ext.Deployable("org_context") {
    title = "Org Context (Optional Pluggable MCP, Go)"
    statement = "Optional, cleanly isolated pure-Go MCP knowledge retrieval service (pgvector + FTS); replaceable by any standard MCP knowledge server."
    placement = "optional_edge"
    binary = "org-context"
    runtime = "go_single_binary"
    implements = [ref.interface("org_context_mcp")]
    uses = [
        ael.Use(ref.component("pkg_httpx")) { purpose = "Enforce post-DNS SSRF IP filtering, redirect controls, TLS 1.2+, and hardened HTTP server defaults for org-context." }
        ael.Use(ref.component("pkg_secret")) { purpose = "Hold credentials in self-redacting secret.Secret values and consolidate text scrubbing onto pkg/secret.Redactor." }
        ael.Use(ref.component("cnpg")) { purpose = "Store pgvector embeddings and FTS index." }
        ael.Use(ref.component("ao_control")) { via = [ref.interface("egress_proxy")], purpose = "Call embedding model alias through egress metering." }
    ]
    forbids = [
        ael.Forbid(ref.component("hatchet")) { reason = "org-context is stateless retrieval/indexing with no orchestrator coupling." }
    ]
}

ext.Deployable("repo_tooling") {
    title = "Deploy Kit, Pack Builders & Repo Scripts"
    statement = "Deployment helpers, smolvm pack builders, dev scripts, and CI automation supporting the repository."
    placement = "build_tool"
    runtime = "cli_scripts"
}

# ============================================================================
# Core Invariants & Constraints (Mechanically Verified)
# ============================================================================

ael.Constraint("deployment_agnostic_platform") {
    title = "Deployment-Agnostic Redistributable Platform"
    statement = "agentic-orchestration contains zero deployment-specific hostnames, personal domains, or fixed machine inventories; every installation supplies its own worker inventory and config."
    category = "policy"
    scope = [
        ref.component("ao_control"),
        ref.component("worker_daemon"),
        ref.component("pkg_httpx"),
        ref.component("pkg_secret"),
        ref.component("workclass_policy"),
        ref.component("openspec"),
        ref.component("acp_broker"),
        ref.component("smol_builder"),
        ref.component("org_context"),
        ref.component("repo_tooling"),
    ]
}

ael.Constraint("ao_runtime_tool_agnostic") {
    title = "AO Runtime Binaries Remain Tool-Agnostic (Zero AEL Coupling)"
    statement = "ao runtime binaries and core libraries (ao-control, worker-daemon, pkg/workclass, ao CLI, and worker-daemon.Dockerfile) make zero assumption that target repositories use AEL and never embed the ael binary, inspect .ael/kcl.mod, or parse AEL diagnostics."
    category = "policy"
    scope = [
        ref.component("ao_control"),
        ref.component("worker_daemon"),
        ref.component("pkg_httpx"),
        ref.component("pkg_secret"),
        ref.component("workclass_policy"),
    ]
}

ael.Invariant("workclass_fail_closed") {
    title = "WorkClass Policy Fails Closed"
    statement = "Invalid workclasses.json overlays, unauthorized callers, protected_paths violations, or budget overruns are refused fail-closed before execution."
    category = "security"
    scope = [
        ref.component("workclass_policy"),
        ref.component("workstream_dispatch"),
        ref.component("story_dispatcher"),
        ref.component("worker_deliverables"),
    ]
}

ael.Invariant("egress_fail_closed_through_nono") {
    title = "Sandbox Egress Fails Closed Through Unmodified Nono"
    statement = "Sandboxes hold zero raw credentials and any request to a host outside the active egress allowlist is refused fail-closed before reaching nono."
    category = "security"
    scope = [ref.component("cp_egress")]
}

ael.Invariant("worker_capability_admission") {
    title = "Capability-Gated Workload Admission"
    statement = "Workers advertise orthogonal capabilities, packs, baselines, and PSI headroom; nested vs lightweight routing matches strictly on declared capabilities."
    category = "safety"
    scope = [ref.component("worker_daemon"), ref.component("ao_control")]
}

ael.Invariant("rbac_approvals_authoritative") {
    title = "Authenticated RBAC Approvals & Append-Only Audit Are Authoritative"
    statement = "Only authenticated human principals holding the approver role via IdP/control-plane RBAC may approve stories, workstreams, or HITL gates, recorded in an append-only Postgres audit log; workers and sandboxes hold zero DB access and never hold approver tokens, while code, .ael/, policy, and prod pins remain protected by forge branch rulesets and CODEOWNERS."
    category = "security"
    scope = [
        ref.component("ao_control"),
        ref.component("api_http"),
        ref.component("api_store_tenant"),
        ref.component("story_dispatcher"),
    ]
}

ael.Invariant("cirehearsal_execution_logs_captured") {
    title = "CI Rehearsal Execution Logs Captured Centrally"
    statement = "Every ci-rehearsal execution must capture both stdout and stderr tails (regardless of exit status or executing worker) and surface them centrally in the CheckRun output so failures are never stranded solely on a worker's local disk."
    category = "consistency"
    scope = [
        ref.component("ci_rehearsal"),
        ref.component("worker_deliverables"),
    ]
}

ael.Invariant("tenant_data_isolation") {
    title = "Multi-Tenant Data Isolation"
    statement = "Tenant-owned ledger rows are strictly isolated per verified TenantID across Go repository boundaries, composite (tenant_id, id) keys, and PostgreSQL FORCE ROW LEVEL SECURITY."
    category = "security"
    scope = [
        ref.component("ao_control"),
        ref.component("api_http"),
        ref.component("api_store_tenant"),
        ref.component("api_store_system"),
    ]
}

ael.Invariant("tenant_scoped_provider_routing_and_credentials") {
    title = "Tenant & User-Scoped Provider Routing and Credential Isolation"
    statement = "Every LLM and ACP provider route, upstream credential resolution (org or personal scope), and outward backend health circuit breaker is isolated per verified TenantID (and Principal/DelegatedBy for personal scope) across both cp_egress and acp_gateway, never falling back globally across tenants or users."
    category = "security"
    scope = [
        ref.component("api_http"),
        ref.component("api_store_tenant"),
        ref.component("cp_egress"),
        ref.component("acp_gateway"),
    ]
}

ael.Invariant("write_to_effect_control_plane_wiring") {
    title = "Write-to-Effect Control-Plane Wiring (No Dead-End Catalog/Policy Tables)"
    statement = "Every persisted tenant catalog, routing, credential, quota, or policy record exposed via control_api must be consumed by its runtime dataplane and proven end-to-end by behavioral two-tenant tests showing API mutations alter live execution."
    category = "consistency"
    scope = [
        ref.component("api_http"),
        ref.component("api_store_tenant"),
        ref.component("cp_egress"),
        ref.component("acp_gateway"),
    ]
}

ael.Invariant("injectable_core_services") {
    title = "Injectable Core Domain Services Shared Across HTTP & Server CLI"
    statement = "Domain business logic lives in DI-injectable, transport-agnostic core services shared by both thin api_http controllers and in-process ao_control_cli server/admin commands (zero business logic in HTTP handlers; zero HTTP calls from the server/admin CLI)."
    category = "consistency"
    scope = [
        ref.component("ao_control_cli"),
        ref.component("api_http"),
        ref.component("api_store_system"),
        ref.component("api_store_tenant"),
    ]
}

ael.Invariant("always_multitenant_single_config_plane") {
    title = "Always Multi-Tenant & Single Configuration Plane"
    statement = "ao executes one always-multi-tenant code path with zero single-tenant mode toggle or if !MultiTenant static-flag/ConfigMap fallbacks; all tenant/domain configuration lives strictly in the database, and remote ao workstation CLIs read installation defaults from $XDG_CONFIG_HOME/ao/config.yml with zero infrastructure-repo coupling."
    category = "consistency"
    scope = [
        ref.component("ao_control_cli"),
        ref.component("api_http"),
        ref.component("ao_cli"),
    ]
}

# ============================================================================
# Core States & End-to-End Flows
# ============================================================================

ael.State(ref.component("openspec"), "plan_spec") {
    title = "Optional Git-Versioned OpenSpec Specs & Breakdowns"
    statement = "Declarative OpenSpec proposals, designs, and story breakdowns stored in Git and optionally imported into ao-control's Postgres ledger."
    form = "store"
    persistence = "replicated"
    access = "shared_read"
    concurrency = "mvcc"
}

ael.State(ref.component("api_store_tenant"), "tenant_ledger") {
    title = "Tenant-Scoped Workstreams, Stories, Sessions & RBAC Approval Audit Ledger"
    statement = "CNPG PostgreSQL and SQLite authoritative tenant-isolated runtime ledger of epics, stories, workstreams, deliveries, interactive sessions, and append-only RBAC-authorized human approval decisions enforced by composite (tenant_id, id) keys and Postgres FORCE ROW LEVEL SECURITY."
    form = "store"
    persistence = "replicated"
    access = "owner_only"
    concurrency = "mvcc"
    preserves = [
        ref.invariant("rbac_approvals_authoritative"),
        ref.invariant("tenant_data_isolation"),
    ]
}

ael.State(ref.component("api_store_system"), "system_registry") {
    title = "Global Tenants, Memberships & Control Tokens Registry"
    statement = "Authoritative system-level registry of tenants, tenant_memberships, schema_migrations, and tenant-bound control_tokens."
    form = "store"
    persistence = "replicated"
    access = "owner_only"
    concurrency = "mvcc"
    preserves = [ref.invariant("tenant_data_isolation")]
}

ael.State(ref.component("acp_broker"), "transcript_journal") {
    title = "Canonical Session Transcript"
    statement = "Append-only portable ACP event log for live multi-viewer streaming and cross-worker session handoff."
    form = "log"
    persistence = "replicated"
    access = "shared_read"
    concurrency = "append_only"
}

ael.Flow("request_to_worker_execution") {
    title = "Request & Alert Intake to Worker Execution"
    statement = "Operator requests, alerts, and optional channel adapters flow through workclass_policy admission into Hatchet and the unified worker_daemon."
    mode = "pipeline"
    trigger = "Operator API/MCP request, OpenObserve alert, or optional channel adapter event"
    steps = [
        ael.Step(ref.component("workstream_dispatch")) { action = "Authenticate caller, evaluate workclass_policy fail-closed, and trigger Hatchet." }
        ael.Step(ref.component("hatchet")) { action = "Route workflow step to any inventory worker matching capabilities, packs, and baselines." }
        ael.Step(ref.component("worker_daemon")) { action = "Boot smolvm or gVisor sandbox and execute Deliverable Adapter." }
    ]
}

ael.Flow("sandbox_egress_and_acp") {
    title = "Zero-Credential Sandbox Execution & Metering"
    statement = "Sandboxes hold zero credentials: LLM/forge egress flows through cp_egress -> nono, while ACP sessions tunnel through acp_gateway."
    mode = "pipeline"
    trigger = "Running sandbox agent tool or LLM request"
    steps = [
        ael.Step(ref.component("acp_broker")) { action = "Multiplex agent stdio inside sandbox and record canonical Transcript." }
        ael.Step(ref.component("acp_gateway")) { action = "Route ACP turns over reverse sandbox tunnel with provider failover and circuit breaker." }
        ael.Step(ref.component("cp_egress").operation("enforce_connect_gate")) { action = "Authenticate attempt token, enforce egress allowlist, meter LLM tokens/quotas, and emit OTLP telemetry." }
        ael.Step(ref.component("nono").operation("inject_credentials")) { action = "Inject real forge/provider credentials at the final hop outside the sandbox." }
    ]
}

ael.Flow("tenant_approval_commit") {
    title = "Tenant-Scoped Unit-of-Work Approval Commit"
    statement = "Authenticates the caller, resolves a verified Principal.TenantID fail-closed, enters Store.WithTx with Postgres app.tenant_id RLS binding, and atomically commits story/gate state plus append-only RBAC audit rows."
    mode = "pipeline"
    trigger = "Authenticated POST /api/stories/:id/decision or POST /api/ao/gates/:id/decision"
    steps = [
        ael.Step(ref.component("api_http").operation("resolve_tenant_context")) { action = "Verify IdP/OIDC claims or introspected control_tokens and fail closed if Principal.TenantID is empty." }
        ael.Step(ref.component("api_store_tenant").operation("with_tx")) { action = "Open a DBTX transaction, bind transaction-local app.tenant_id for Postgres FORCE ROW LEVEL SECURITY, and construct tenant-scoped Repos." }
        ael.Step(ref.component("api_store_tenant").operation("persist_approval_decision")) { action = "Atomically update tenant-scoped story/HITL state via WorkRepo/ApprovalRepo and append immutable approval_audit rows." }
    ]
    preserves = [
        ref.invariant("rbac_approvals_authoritative"),
        ref.invariant("tenant_data_isolation"),
    ]
}

# ============================================================================
# Architectural Decisions & Rejected Alternatives
# ============================================================================

ael.Decision("lean_modular_monolith_control_plane") {
    title = "Single Lean Go Control-Plane Deployable with Strict Module Boundaries"
    statement = "Consolidate control-plane modules (API, romcp, acp_gateway, egress, embedded Svelte UI) into one lean Go binary (ao-control) enforced by AEL Module boundaries, with optional --role=all|control|egress|acp isolation."
    rationale = "Minimizes RAM, operational fragility, and K8s coupling for redistributable single-box and homelab installs while preserving zero-shared-memory blast-radius isolation via --role."
    governs = [ref.component("ao_control"), ref.component("cp_egress"), ref.component("acp_gateway"), ref.component("workstream_dispatch"), ref.component("romcp")]
    rejected_alternatives = {
        microservice_sprawl = "Running separate Deployments for cp-api, cp-egress, acp-gateway, romcp, workbench, and steward-worker multiplies RAM, NetworkPolicies, and K8s operational complexity."
        tangled_monolith = "Collapsing processes without strict AEL-enforced Module boundaries allows egress, DB rows, and wire DTOs to leak across layers."
    }
}

ael.Decision("rbac_and_postgres_approval_custody") {
    title = "Split Concerns: IdP RBAC + Postgres Approval Ledger, Git for Code/Specs/CODEOWNERS"
    statement = "User identity, RBAC roles (operator/planner/approver), work/story tracking, and auditable approvals live in ao-control backed by the IdP (OIDC/forward-auth/WebAuthn) and CNPG PostgreSQL; Git holds code, architecture (.ael/), policy (pkg/workclass), prod release pins, and optional OpenSpec design docs protected natively by forge branch rulesets and CODEOWNERS."
    rationale = "Retires ~1,800 LOC of custom SSH-signed Git history walking (plan-decisions-in-git) and duplicate forge scraping originally built as a pre-RBAC legacy orchestrator workaround, keeps workers pure compute with zero local spec-store signature verification, and makes ao-control cleanly redistributable without keys.yaml or FIDO2 SSH ceremony."
    governs = [ref.component("ao_control"), ref.component("openspec"), ref.component("worker_daemon")]
    rejected_alternatives = {
        git_ssh_walk_as_rbac = "Using SSH-signed Git commits (openspec/decisions/*.yaml, keys.yaml, PLANLIB_ROOT_KEY) as a stand-in for user RBAC duplicates IdP auth, requires custom git-log/ssh-keygen crypto in control plane and workers, and does not cover non-OpenSpec workflows (ops-repair, interactive sessions, remote MCP tasks)."
        unprotected_git_boundaries = "Storing runtime approvals in Postgres must never weaken code, architecture, or prod-deploy custody; .ael/, pkg/workclass/, and prod Flux pins remain enforced by Git forge branch protection and CODEOWNERS."
    }
}

ael.Decision("single_orchestrator_hatchet") {
    title = "Hatchet as Single Durable Orchestrator (Legacy Orchestrator Retired)"
    statement = "All autonomous engineering stories, stewards, interactive leases, and warm-vm CI run through Hatchet; the legacy orchestrator has been retired."
    rationale = "Running a legacy orchestrator and Hatchet side-by-side splits scheduling, resource accounting, and session lifecycle across two orchestrators."
    governs = [ref.component("hatchet"), ref.component("worker_daemon"), ref.component("ao_control")]
    rejected_alternatives = {
        dual_orchestrators = "Maintaining a frozen legacy SQLite orchestrator fork alongside Hatchet duplicates dispatch, leasing, and retry loops."
    }
}

ael.Decision("single_worker_binary") {
    title = "Single Unified Capability-Advertising Worker Daemon"
    statement = "All worker inventory hosts (bare-metal/VM hosts and in-cluster gVisor pools) run one worker-daemon binary advertising capabilities, packs, and warm baselines."
    rationale = "Separate runner daemons cause split-brain resource accounting, unadvertised pack faults, and host-pinned bottlenecks."
    governs = [ref.component("worker_daemon")]
    rejected_alternatives = {
        separate_steward_worker_binary = "cmd/steward-worker was split out solely to dodge an overnight merge conflict and was folded back into worker-daemon."
        self_hosted_gha_runners = "Standalone self-hosted CI runners bypass worker-daemon PSI/headroom gating and serialize CI outside the worker inventory."
        hardcoded_host_pinning = "Routing jobs to hardcoded hostnames breaks portability across arbitrary user deployments and leaves other capable inventory workers idle."
    }
}

ael.Decision("worker_coordinated_warm_caches") {
    title = "Worker-Daemon + Hatchet + AO-Control as Sole Deployment-Agnostic Warm-Cache Coordinator"
    statement = "worker-daemon, Hatchet, and ao-control are the sole coordinators of warm nested-VM baseline lifecycle and orphan sandbox garbage collection, configured strictly via deployment-agnostic worker.json and control-plane flags/env knobs; out-of-band systemd warm-baseline/reaper timers, inline PR baseline rebuilds, and hardcoded deployment scripts/prefixes in agentic-orchestration are forbidden."
    rationale = "Out-of-band systemd timers and inline PR fallbacks launch heavy nested VMs outside Hatchet slot/RAM visibility, race PR rehearsals, and leak deployment-specific paths; slot-bounded Hatchet warm-baseline-refresh workflows, dynamic worker labels (baseline_ci_base_os, baseline_ci_base_compat, baseline_ci_base_state), ListWorkers freshness gating, and in-process worker GC keep scheduling atomic and portable across heterogeneous hosts."
    governs = [ref.component("worker_daemon"), ref.component("ao_control"), ref.component("hatchet")]
    rejected_alternatives = {
        out_of_band_systemd_timers = "Running systemd warm-baseline-refresh or sandbox-reaper timers on worker hosts launches 28 GiB nested VMs invisible to Hatchet slot accounting and races active CI jobs."
        inline_pr_baseline_rebuilds = "Falling back to cold 20-minute baseline rebuilds inside a PR ci-rehearsal slot starves PR queues and masks stale worker state; workers bounce mismatches with retryable ErrCapacityUnavailable instead."
        hardcoded_deployment_scripts = "Hardcoding deployment-specific repository paths, script names, or sandbox prefixes inside worker-daemon or ao-control breaks deployment-agnostic portability."
    }
}

ael.Decision("pure_go_core_libraries") {
    title = "Pure-Go Core Libraries (workclass_policy, slim openspec) & Retired Python Workbench"
    statement = "workclass_policy and slim pure-Go openspec are the single canonical Go libraries; Python workbench and legacy Python planlib are retired with the pruned Svelte SPA embedded directly in ao-control."
    rationale = "Eliminates diverging workclasses.json evaluators across Go/Python, replaces worker-daemon's broken PlanStore mock with ao-control-dispatched payloads, and removes Python and runtime Node.js OpenSpec from ao core."
    governs = [ref.component("workclass_policy"), ref.component("openspec"), ref.component("ao_control")]
    rejected_alternatives = {
        python_policy_evaluator = "Re-implementing workclasses.json in Python drifts from Go control-plane rules."
        per_module_workclass_copy = "Copying workclass or plan-store parsers into worker-daemon causes silent divergence from control-plane."
        port_full_legacy_planlib = "Porting all 4.2k LOC of Python planlib (including gitlog/decisions/forge.py) duplicates ao-control RBAC, Postgres execution_store, and forge_sync."
        keep_bolting_features_onto_workbench = "Adding new backend APIs or local session spawners into Python workbench compounds language and policy fragmentation."
    }
}

ael.Decision("optional_edge_uis_and_context") {
    title = "Channel Adapters & Org Context as Optional Edge Components"
    statement = "Slack/Discord channel_adapters (deferred, talking strictly via control_api) and org_context MCP are optional edge components with zero core dependency."
    rationale = "Keeps core ao lean, self-contained, and free of unused chat adapters or heavyweight search stacks."
    governs = [ref.component("channel_adapters"), ref.component("org_context")]
    rejected_alternatives = {
        mandatory_chat_intake = "Requiring Slack/Discord intake in core adds unneeded complexity when no chat users exist yet."
        heavyweight_onyx_vespa = "Onyx/Vespa requires 8-16 GiB RAM JVM/C++ + Redis + Celery and gates ACLs behind Enterprise."
    }
}

ael.Decision("multi_tenant_uow_store") {
    title = "Shared-Schema Multi-Tenant Isolation with Unit-of-Work Store & Per-Entity Repositories"
    statement = "Isolate company data in a single PostgreSQL/SQLite schema via mandatory tenant_id columns, composite (tenant_id, id) keys, PostgreSQL FORCE ROW LEVEL SECURITY, and a Unit-of-Work Store (Store.System / Store.Read / Store.WithTx) handing per-entity repositories a shared DBTX with unexported TenantID."
    rationale = "Eliminates scattered in-method BeginTx calls, makes cross-repository atomic commits the default, keeps SQLite test parity, and enforces defense-in-depth across Go's type system, SQL predicates, composite FKs, and Postgres RLS."
    governs = [
        ref.component("api_domain"),
        ref.component("api_store_system"),
        ref.component("api_store_tenant"),
        ref.component("api_http"),
        ref.component("attempt_tokens"),
    ]
    rejected_alternatives = {
        db_per_tenant = "Physical DB-per-tenant sharding breaks SQLite test parity and complicates CNPG migrations, connection pooling, and Hatchet dispatch."
        scattered_begin_tx_on_store = "Exposing un-scoped entity methods directly on Store with internal s.db.BeginTx prevents atomic multi-repo writes and allows handlers to forget tenant scoping."
        ancestor_state_bypass = "Attaching ledger State to ao_control and bypassing arch/state-access for descendants weakens encapsulation; owning tenant_ledger on api_store_tenant and system_registry on api_store_system preserves strict owner_only state boundaries."
    }
}

ael.Decision("pre_http_superadmin_tenant_install") {
    title = "Pre-HTTP Superadmin Platform Tenant Install via Injected Core Services"
    statement = "Onboarding the initial superadmin platform tenant uses a pre-network server command (`ao-control install`) housed in its own transport-free package (`control-plane/internal/admin`, AEL module `ao_admin`, forbidding `net/http` and `api_http`) wired directly to DI-injectable core services (`control-plane/internal/api/service`, AEL module `api_service`, forbidding `net/http` and `api_http`) to atomically create the sole immutable `is_platform_admin=true` tenant (enforced by a DB partial unique index and immutability trigger) and initial admin identity binding before HTTP is ever exposed; `ao-control` fails closed on HTTP startup if no superadmin platform tenant exists."
    rationale = "Separating `internal/admin` and `internal/api/service` into dedicated packages lets Go's compiler, AEL `forbids`, and `depguard` mechanically guarantee zero HTTP client/transport coupling; prevents unauthenticated first-caller hijack on fresh deployments; keeps first-tenant onboarding data out of SQL migrations (while leaving migrations free for legitimate schema changes, backfills, and data manipulations); and ensures single-org self-hosted installs use the exact same always-multi-tenant model as multi-org deployments."
    governs = [
        ref.component("ao_control_cli"),
        ref.component("api_http"),
        ref.component("api_store_system"),
        ref.component("api_store_tenant"),
    ]
    rejected_alternatives = {
        business_logic_in_http_handlers = "Embedding tenant/catalog/onboarding transactions directly in net/http handlers forces admin/install CLIs to duplicate logic or make HTTP calls."
        install_in_http_or_main_only = "Placing install logic directly inside `cmd/ao-control` alongside HTTP servers instead of a dedicated transport-free `internal/admin` package weakens package-level `net/http` isolation."
        http_based_first_tenant_install = "Creating the first superadmin tenant over live HTTP introduces an unauthenticated first-caller hijack race before the database is initialized."
        seed_first_tenant_in_migration = "Migrations may legitimately perform data manipulations or reference backfills, but onboarding the first tenant is installation-specific identity/config data that belongs in `ao-control install`, not in a SQL migration."
        single_tenant_mode_flag = "Maintaining a MultiTenant bool flag breeds divergent if !MultiTenant auth and static-flag bypasses; a single-org install is simply a multi-tenant deployment with one superadmin platform tenant."
    }
}

# ============================================================================
# External Package Bindings (Enforce External Forbids Mechanically)
# ============================================================================

impl.Bind(ref.component("cnpg")) {
    packages = [
        "database/sql",
        "github.com/jackc/pgx/v5",
        "modernc.org/sqlite",
    ]
}

impl.Bind(ref.component("hatchet")) {
    packages = [
        "github.com/hatchet-dev/hatchet",
    ]
}

impl.Bind(ref.component("nono")) {
    packages = [
        "github.com/nolabs-ai/nono",
    ]
}

# ============================================================================
# Top-Level Code Ownership & Verifier Bindings
# ============================================================================

impl.Bind(ref.component("acp_broker")) {
    owns = [
        impl.glob("acp-broker/Makefile"),
        impl.glob("acp-broker/cmd/acp-broker/*.go"),
        impl.glob("acp-broker/examples/pi/*.ts"),
        impl.glob("acp-broker/internal/agentproc/*.go"),
        impl.glob("acp-broker/internal/broker/*.go"),
        impl.glob("acp-broker/internal/latest/*.go"),
        impl.glob("acp-broker/internal/registry/*.go"),
        impl.glob("acp-broker/internal/resume/*.go"),
        impl.glob("acp-broker/internal/sessionclient/*.go"),
        impl.glob("acp-broker/internal/telemetry/*.go"),
        impl.glob("acp-broker/internal/telemetry/otlp/*.go"),
        impl.glob("acp-broker/internal/transcript/*.go"),
        impl.glob("acp-broker/internal/transport/*.go"),
    ]
}

impl.Bind(ref.component("smol_builder")) {
    owns = [
        impl.glob("smol-builder/Makefile"),
        impl.glob("smol-builder/cmd/smol-builder/*.go"),
        impl.glob("smol-builder/examples/go-libpq/ci/*.Dockerfile"),
        impl.glob("smol-builder/internal/build/*.go"),
        impl.glob("smol-builder/internal/latest/*.go"),
        impl.glob("smol-builder/internal/runner/*.go"),
        impl.glob("smol-builder/internal/stack/*.go"),
        impl.glob("smol-builder/internal/factory/*.go"),
        impl.glob("smol-builder/layers/*.go"),
        impl.glob("smol-builder/layers/base/Dockerfile"),
        impl.glob("smol-builder/layers/go/Dockerfile"),
        impl.glob("smol-builder/layers/node/Dockerfile"),
        impl.glob("smol-builder/layers/python/Dockerfile"),
        impl.glob("smol-builder/layers/rust/Dockerfile"),
    ]
}

impl.Bind(ref.component("pkg_httpx")) {
    owns = [
        impl.glob("pkg/httpx/Makefile"),
        impl.glob("pkg/httpx/*.go"),
    ]
}

impl.Bind(ref.component("pkg_secret")) {
    owns = [
        impl.glob("pkg/secret/Makefile"),
        impl.glob("pkg/secret/*.go"),
    ]
}

impl.Bind(ref.component("openspec")) {
    owns = [
        impl.glob("pkg/openspec/Makefile"),
        impl.glob("pkg/openspec/*.go"),
        impl.glob("pkg/openspec/cmd/openspec-plan/*.go"),
    ]
    code = [impl.symbol("Validate", file="pkg/openspec/validate.go")]
}

impl.Bind(ref.component("workclass_policy")) {
    owns = [
        impl.glob("pkg/workclass/Makefile"),
        impl.glob("pkg/workclass/*.go"),
        impl.glob("pkg/workclass/presets/*.json"),
    ]
    code = [impl.symbol("NewPolicyEvaluator", file="pkg/workclass/evaluator.go")]
}

impl.Bind(ref.component("org_context")) {
    owns = [
        impl.glob("org-context/Makefile"),
        impl.glob("org-context/cmd/org-context/*.go"),
        impl.glob("org-context/internal/orgctx/*.go"),
        impl.glob("org-context/internal/orgctx/migrations/*.sql"),
        impl.glob("control-plane/images/org-context.Dockerfile"),
    ]
}

impl.Bind(ref.component("repo_tooling")) {
    owns = [
        impl.glob("Makefile"),
        impl.glob("deploy/**"),
        impl.glob("e2e/*.yaml"),
        impl.glob(".github/**"),
        impl.glob("tools/archlint/Makefile"),
        impl.glob("tools/archlint/cmd/archlint/*.go"),
        impl.glob("tools/archlint/analyzers/*.go"),
        impl.glob("tools/archlint/analyzers/testdata/src/*/*.go"),
        impl.glob("control-plane/internal/archtest/*.go"),
        impl.glob("control-plane/features/*.feature"),
        impl.glob("control-plane/features/*.go"),
    ]
}

impl.Bind(ref.invariant("workclass_fail_closed")) {
    verified_by = [
        impl.symbol("TestWorkClassConfigFlagInvalidOverlayFailsClosed"),
        impl.symbol("TestSpawnWorkstream_AuthAndUnauthorizedCallersFailClosed"),
    ]
}

impl.Bind(ref.invariant("egress_fail_closed_through_nono")) {
    verified_by = [
        impl.symbol("TestHostNotAllowed"),
    ]
}

impl.Bind(ref.invariant("worker_capability_admission")) {
    verified_by = [
        impl.symbol("TestPSIHysteresisGatePausesPollingAndAdvertisesDeclaration"),
        impl.symbol("TestBuildLeasePlacementCapabilityOnly"),
    ]
}

impl.Bind(ref.invariant("rbac_approvals_authoritative")) {
    verified_by = [
        impl.symbol("TestAuthentikForwardAuthAndUntrustedPeerSpoofing"),
        impl.symbol("TestStories_CRUDAndRBACApprovalAudit"),
        impl.symbol("TestAOGateDecisionRBACDualAuditAndHITLSettle"),
        impl.symbol("TestArch_HTTPRoutesAuthCoverage", file="control-plane/internal/archtest/arch_test.go", purpose="Typed Go AST audit ensuring every HTTP route in api_http is wrapped in Authenticator middleware or explicitly allowlisted"),
    ]
}

impl.Bind(ref.invariant("tenant_data_isolation")) {
    verified_by = [
        impl.symbol("TestCrossTenantIsolation"),
        impl.symbol("TestPostgresRLSAll24TenantTablesAndImmutability"),
        impl.symbol("TestArch_PersistenceAndTransportBoundaries", file="control-plane/internal/archtest/arch_test.go", purpose="Typed Go AST audit enforcing narrow DBTX, zero repo tx lifecycle, and SQL pool opening strictly inside internal/api/store"),
    ]
}

impl.Bind(ref.invariant("tenant_scoped_provider_routing_and_credentials")) {
    verified_by = [
        impl.symbol("TestOpenBaoMultiTenantPathIsolationAndFailClosed"),
        impl.symbol("TestACPSubPoolAndScopedBreakerAndSandboxKeyTenantIsolation"),
        impl.symbol("TestEgressTenantScopedProviderRoutesAndBreakerIsolation", file="control-plane/internal/egress/security_multitenant_test.go", purpose="Verifies tenant-scoped provider_routes routing and per-tenant circuit breaker isolation in cp_egress"),
    ]
}

impl.Bind(ref.invariant("write_to_effect_control_plane_wiring")) {
    verified_by = [
        impl.symbol("TestWorkClassConfigFlagInvalidOverlayFailsClosed"),
        impl.symbol("TestArch_WriteToEffectNoDeadEndCatalogResources", file="control-plane/internal/archtest/arch_test.go", purpose="Typed Go AST audit verifying every Control API catalog/metering/flow resource has a live non-CRUD runtime consumer"),
        impl.file("control-plane/features/write_to_effect_catalog.feature", purpose="Executable two-tenant Gherkin acceptance scenarios proving Control API catalog/workclass/quota/provider_routes writes alter live runtime behavior"),
        impl.file("control-plane/features/write_to_effect_dataplane_and_governance.feature", purpose="Executable two-tenant Gherkin acceptance scenarios proving flows, provider connections, usage records, ACP gateway breakers, RBAC/MFA approvals, sessions, and webhooks drive live runtime behavior under PostgreSQL FORCE RLS"),
        impl.file("control-plane/features/steps_harness_test.go", purpose="Real-store, real-HTTP, real-ForgeSync, real-WorkClassEvaluator, real-Spawner, and real-EgressGate Godog step harness"),
        impl.symbol("TestControlPlaneBehavioralFeatures", file="control-plane/features/godog_test.go", purpose="Strict Godog behavioral test runner (Strict: true)"),
    ]
}

impl.Bind(ref.invariant("injectable_core_services")) {
    verified_by = [
        impl.symbol("TestArch_PersistenceAndTransportBoundaries", file="control-plane/internal/archtest/arch_test.go", purpose="Typed Go AST audit forbidding net/http and api/http imports or references in internal/api/service and internal/admin"),
        impl.symbol("TestRunInstall_PreHTTPPlatformAdminAndFailClosedVerify", file="control-plane/internal/admin/install_test.go", purpose="In-process pre-HTTP ao-control install and bootstrap verification test"),
        impl.symbol("TestControlRoleStartupFailsClosedWhenUnbootstrapped", file="control-plane/cmd/ao-control/main_test.go", purpose="Fail-closed HTTP startup test when no superadmin platform tenant is installed"),
        impl.file("control-plane/features/install_and_admin.feature", purpose="Executable Godog feature proving unbootstrapped fail-closed startup and in-process ao-control install"),
    ]
}

impl.Bind(ref.invariant("always_multitenant_single_config_plane")) {
    verified_by = [
        impl.symbol("TestArch_PersistenceAndTransportBoundaries", file="control-plane/internal/archtest/arch_test.go", purpose="Typed Go AST audit enforcing single-configuration-plane ForgeSync wiring and always-multi-tenant cmd/ao-control composition (zero MultiTenant/ForgeRepos fields or toggles)"),
        impl.symbol("TestMultiTenantCLIFlagsAndValidation", file="control-plane/cmd/ao-control/multi_tenant_test.go", purpose="Verifies ao-control is always multi-tenant and rejects removed -multi-tenant and -forge-repos flags fail-closed"),
        impl.file("control-plane/features/ao_config.feature", purpose="Executable Gherkin scenarios for declarative $XDG_CONFIG_HOME/ao/config.yml defaults and override precedence"),
        impl.symbol("TestControlPlaneBehavioralFeatures", file="control-plane/features/godog_test.go", purpose="Strict Godog behavioral test runner"),
        impl.symbol("TestLoadClientConfig_XDGAndPrecedence"),
    ]
}

impl.Bind(ref.invariant("cirehearsal_execution_logs_captured")) {
    verified_by = [
        impl.symbol("TestPollerStreamsLiveProgressAndHatchetLogsToCheckRun"),
        impl.symbol("TestFormatLogDetailsAndTailOutput"),
        impl.symbol("TestRunnerStreamsLiveLogsToSink"),
    ]
}

impl.Bind(ref.constraint("deployment_agnostic_platform")) {
    verified_by = [
        impl.symbol("TestPresetsAndDefaultsContainZeroDeploymentHardcoding"),
    ]
}

impl.Bind(ref.constraint("ao_runtime_tool_agnostic")) {
    verified_by = [
        impl.symbol("TestOpsRepairPresetSingleSourceOfTruthAndRepoToolAgnosticism"),
    ]
}

# ============================================================================
# Security Pack Trust Boundaries & Primary WorkClass/Nono Operations
# ============================================================================

security.Label(ref.component("worker_daemon")) { privilege = "untrusted" }
security.Label(ref.component("acp_broker")) { privilege = "untrusted" }
security.Label(ref.component("external_chat")) { privilege = "untrusted" }
security.Label(ref.component("cnpg")) { privilege = "privileged" }
security.Label(ref.component("nono")) { privilege = "privileged" }
security.Label(ref.component("workclass_policy")) { privilege = "internal" }

security.Label(ref.interface("control_api")) { integrity = "untrusted" }
security.Label(ref.interface("egress_proxy")) { integrity = "untrusted" }
security.Label(ref.interface("nono_proxy")) { confidentiality = "secret" }
security.Label(ref.component("api_store_tenant").state("tenant_ledger")) { integrity = "trusted" }
security.Label(ref.component("api_store_system").state("system_registry")) { integrity = "trusted" }

ael.Operation(ref.component("nono"), "inject_credentials") {
    title = "Inject Final-Hop Forge & Provider Credentials"
    statement = "Injects real forge and provider credentials outside sandboxes strictly after cp_egress host-allowlist and token checks pass."
    interface = ref.interface("nono_proxy")
    preserves = [ref.invariant("egress_fail_closed_through_nono")]
}

ael.Operation(ref.component("workclass_policy"), "evaluate_gate") {
    title = "Evaluate WorkClass Pre-Execute & Ship Gate"
    statement = "Evaluates WorkClass gate policies fail-closed for pre-execute and ship transitions."
    preserves = [ref.invariant("workclass_fail_closed")]
}

security.Label(ref.component("workclass_policy").operation("evaluate_gate")) {
    sanitizes = [ref.invariant("workclass_fail_closed")]
}

impl.Bind(ref.component("workclass_policy").operation("evaluate_gate")) {
    code = [impl.symbol("EvaluateGate", file="pkg/workclass/evaluator.go")]
    verified_by = [impl.symbol("TestCheckGateResolution")]
}

ael.Operation(ref.component("workclass_policy"), "evaluate_paths") {
    title = "Evaluate Diff Paths Against Protected & Scope Rules"
    statement = "Evaluates repository diff paths fail-closed against mandatoryProtectedPaths, overlay protected_paths, and scope boundaries."
    preserves = [ref.invariant("workclass_fail_closed")]
}

security.Label(ref.component("workclass_policy").operation("evaluate_paths")) {
    sanitizes = [ref.invariant("workclass_fail_closed")]
}

impl.Bind(ref.component("workclass_policy").operation("evaluate_paths")) {
    code = [impl.symbol("EvaluatePaths", file="pkg/workclass/evaluator.go")]
    verified_by = [impl.symbol("TestCheckPathsProtectedRenamesAndTraversal")]
}

ael.Operation(ref.component("workclass_policy"), "load_overlay") {
    title = "Load & Validate WorkClass Overlay Config"
    statement = "Loads workclasses.json overlays with strict schema validation and fail-closed mandatoryProtectedPaths union semantics."
    preserves = [ref.invariant("workclass_fail_closed")]
}

security.Label(ref.component("workclass_policy").operation("load_overlay")) {
    sanitizes = [ref.invariant("workclass_fail_closed")]
}

impl.Bind(ref.component("workclass_policy").operation("load_overlay")) {
    code = [impl.symbol("LoadOverlay", file="pkg/workclass/overlay.go")]
    verified_by = [impl.symbol("TestParseOverlayInvalidFailsClosed")]
}
