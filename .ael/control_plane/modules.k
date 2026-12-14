import ael
import ael.ref
import ael.impl
import ext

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
        ael.Forbid(ref.component("api_store")) { reason = "Domain core never imports SQL persistence or migration internals." }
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

ext.Module("api_store") {
    parent = ref.component("ao_control")
    visibility = "internal"
    title = "Control-Plane CNPG Postgres & SQLite Store + PlanSync Importer"
    statement = "Versioned embedded SQL migrations (001 execution state, 002 interactive sessions, 003 work ledger, append-only RBAC approval_audit, durable HITL approvals), dual-dialect pgx/v5 + pure-Go SQLite persistence, and internal pkg/openspec PlanSyncer."
    runtime = "in_process_go_package"
    preserves = [ref.invariant("rbac_approvals_authoritative")]
    uses = [
        ael.Use(ref.component("api_domain")) { purpose = "Persist and validate canonical control-plane domain records and fail-closed RBAC approval transitions." }
        ael.Use(ref.component("openspec")) { purpose = "Validate and import optional Git-versioned OpenSpec plans, breakdowns, and story DAGs via PlanSyncer." }
        ael.Use(ref.component("cnpg")) { purpose = "Store authoritative execution state, interactive sessions, workstreams, stories, durable HITL approvals, and append-only approval_audit rows." }
    ]
    forbids = [
        ael.Forbid(ref.component("cp_egress")) { reason = "Persistence store stays decoupled from egress proxy internals." }
        ael.Forbid(ref.component("acp_gateway")) { reason = "Persistence store stays decoupled from ACP gateway internals." }
        ael.Forbid(ref.component("romcp")) { reason = "Persistence store never imports read-only observability MCP handlers." }
        ael.Forbid(ref.component("channel_adapters")) { reason = "Persistence store never imports external chat adapters." }
    ]
}

ext.Module("api_http") {
    parent = ref.component("ao_control")
    visibility = "internal"
    title = "Control-Plane HTTP Auth, RBAC, CSRF & Operator API Transport"
    statement = "HTTP transport layer enforcing Authentik forward-auth, OIDC PKCE/JWKS/Device-Flow, local scrypt + HMAC sessions, Bearer operator tokens, CSRF/Origin checks, fail-closed operator/planner/approver RBAC middleware, and /api/{me,auth/mode,about,login,logout,auth/login,auth/callback} routes."
    runtime = "in_process_go_package"
    implements = [ref.interface("control_api")]
    preserves = [ref.invariant("rbac_approvals_authoritative")]
    uses = [
        ael.Use(ref.component("api_domain")) { purpose = "Resolve canonical Principal identities, normalize RBAC roles, and enforce fail-closed role and MFA checks." }
        ael.Use(ref.component("api_store")) { purpose = "Persist and query stories, append-only RBAC approval_audit rows, deliveries, forge sync state, attention items, workstreams, goals, HITL gates, PlanSync runs, interactive sessions, capability grants, session events, provider connections, and escalations." }
        ael.Use(ref.component("openspec")) { purpose = "Validate declarative planning stores, build project graphs, and serve change requirement details." }
        ael.Use(ref.component("files_policy")) { purpose = "Validate session workspace bindings and mint/verify HMAC-SHA256 files:// WebDAV capability grants." }
        ael.Use(ref.component("workclass_policy")) { purpose = "Read declarative planning_store project config, derive capability-only interactive session placement, and evaluate canonical WorkClass admission, scope, protected_paths, and budget ceilings fail-closed before dispatch." }
        ael.Use(ref.component("billing")) { purpose = "Normalize billing modes, usage summaries, and empirical subscription quota DTOs for /api/egress/*." }
        ael.Use(ref.component("hatchet")) { via = [ref.interface("hatchet_grpc")], purpose = "Trigger, inspect, and cancel Hatchet v1 interactive:sandbox-lease runs." }
        ael.Use(ref.component("openobserve")) { purpose = "Propagate W3C traceparent/request correlation and emit OTLP/HTTP trace spans for remote tasks, MCP calls, and interactive session turns." }
        ael.Use(ref.component("idp")) { purpose = "Authenticate human principals via Authentik forward-auth headers, OIDC PKCE/JWKS, and RFC 8628 Device Flow." }
    ]
    forbids = [
        ael.Forbid(ref.component("cp_egress")) { reason = "HTTP API layer stays decoupled from egress proxy internals." }
        ael.Forbid(ref.component("acp_gateway")) { reason = "HTTP API layer stays decoupled from ACP gateway internals." }
        ael.Forbid(ref.component("romcp")) { reason = "HTTP API layer stays decoupled from read-only observability MCP handlers." }
        ael.Forbid(ref.component("channel_adapters")) { reason = "HTTP API layer never imports optional external chat adapters." }
        ael.Forbid(ref.component("cnpg")) { reason = "SQL drivers and database connections belong strictly in api_store, never api_http." }
    ]
}

ext.Module("attempt_tokens") {
    parent = ref.component("ao_control")
    visibility = "internal"
    title = "Attempt Tokens & Scoped GitHub App Forge Minter"
    statement = "Sortie-free attempt-token minting, revocation, introspection, and scoped GitHub App installation token minting for HA-safe on-demand egress hydration (mounted in ao-control --role=control)."
    runtime = "in_process_go_package"
    implements = [ref.interface("control_api")]
    uses = [
        ael.Use(ref.component("forge_and_specs")) { purpose = "Mint repository-scoped GitHub App installation access tokens." }
    ]
    forbids = [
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
    forbids = [
        ael.Forbid(ref.component("cp_egress")) { reason = "Bundle store stays decoupled from egress proxy internals." }
        ael.Forbid(ref.component("acp_gateway")) { reason = "Bundle store stays decoupled from ACP gateway internals." }
        ael.Forbid(ref.component("romcp")) { reason = "Bundle store never imports read-only observability MCPs." }
        ael.Forbid(ref.component("channel_adapters")) { reason = "Bundle store never imports external chat adapters." }
        ael.Forbid(ref.component("attempt_tokens")) { reason = "Bundle store stays decoupled from token service internals." }
        ael.Forbid(ref.component("web_ui")) { reason = "Bundle store never imports embedded SPA handlers." }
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
        ael.Use(ref.component("hatchet")) { via = [ref.interface("hatchet_grpc")], purpose = "Trigger durable Hatchet engineering Deliverable Adapter workflows." }
    ]
    forbids = [
        ael.Forbid(ref.component("cp_egress")) { reason = "Story dispatcher stays decoupled from egress proxy internals." }
        ael.Forbid(ref.component("acp_gateway")) { reason = "Story dispatcher stays decoupled from ACP gateway transport." }
        ael.Forbid(ref.component("romcp")) { reason = "Story dispatcher never imports read-only observability MCPs." }
        ael.Forbid(ref.component("channel_adapters")) { reason = "Story dispatcher never depends on optional external chat adapters." }
        ael.Forbid(ref.component("bundle_store")) { reason = "Story dispatcher stays decoupled from bundle storage internals." }
        ael.Forbid(ref.component("web_ui")) { reason = "Story dispatcher never imports embedded SPA handlers." }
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
    ]
}
ext.Module("cp_egress") {
    parent = ref.component("ao_control")
    visibility = "internal"
    title = "Egress Gate & LLM Metering Module"
    statement = "Sandbox CONNECT allowlist, LLM TLS-MITM metering, quotas, and OTLP telemetry chained in front of unmodified nono (splitting intake/romcp out into control role in Step C)."
    runtime = "in_process_go_package"
    implements = [ref.interface("egress_proxy")]
    preserves = [ref.invariant("egress_fail_closed_through_nono")]
    uses = [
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
    ]
}

ext.Module("acp_gateway") {
    parent = ref.component("ao_control")
    visibility = "internal"
    title = "ACP Provider Router & Sandbox Tunnel"
    statement = "Centralized LLM/ACP provider catalog, circuit breaker, and reverse tunnel broker for sandboxed agents."
    runtime = "in_process_go_package"
    implements = [ref.interface("acp_tunnel")]
    uses = [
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
        ael.Use(ref.component("workclass_policy")) { purpose = "Enforce fail-closed workclass admission before dispatching." }
        ael.Use(ref.component("hatchet")) { via = [ref.interface("hatchet_grpc")], purpose = "Trigger durable Hatchet workflows." }
    ]
    forbids = [
        ael.Forbid(ref.component("acp_gateway")) { reason = "Workstream dispatcher stays decoupled from ACP gateway transport." }
        ael.Forbid(ref.component("channel_adapters")) { reason = "Core dispatch never depends on optional external chat adapters." }
        ael.Forbid(ref.component("web_ui")) { reason = "Workstream dispatcher never imports embedded SPA handlers." }
    ]
}

ext.Module("romcp") {
    parent = ref.component("ao_control")
    visibility = "internal"
    title = "Read-Only Observability & Cluster MCP"
    statement = "Serves fail-closed read-only MCP tools (openobserve-ro, cluster-ro, factory-state) for stewards and agents."
    runtime = "in_process_go_package"
    uses = [
        ael.Use(ref.component("openobserve")) { purpose = "Execute bounded read-only telemetry queries." }
    ]
    forbids = [
        ael.Forbid(ref.component("cp_egress")) { reason = "Read-only MCP handlers never depend on egress proxy internals." }
        ael.Forbid(ref.component("acp_gateway")) { reason = "Read-only MCP handlers never depend on ACP gateway." }
        ael.Forbid(ref.component("workstream_dispatch")) { reason = "Read-only MCP handlers never dispatch workstreams." }
        ael.Forbid(ref.component("channel_adapters")) { reason = "Read-only MCP handlers never depend on optional chat adapters." }
        ael.Forbid(ref.component("web_ui")) { reason = "Read-only MCP handlers never import embedded SPA handlers." }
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
        ael.Use(ref.component("workclass_policy")) { purpose = "Currently references workclass presets (migrating behind control_api in Step C)." }
    ]
    forbids = [
        ael.Forbid(ref.component("cp_egress")) { reason = "Channel adapters never import sandbox egress proxy code." }
        ael.Forbid(ref.component("acp_gateway")) { reason = "Channel adapters never import ACP gateway internals." }
        ael.Forbid(ref.component("romcp")) { reason = "Channel adapters never import read-only MCP internals." }
        ael.Forbid(ref.component("web_ui")) { reason = "Channel adapters never import embedded SPA handlers." }
    ]
}

ext.Module("cp_legacy_compose") {
    parent = ref.component("ao_control")
    visibility = "internal"
    title = "Control-Plane Legacy Compose, PKI & Probes"
    statement = "Local rootless-Podman compose tooling (cpctl, pki, pomerium, workers, cp-probe, livetest) kept quarantined for local dev scenarios."
    runtime = "in_process_go_package"
}

ext.Module("ao_cli") {
    parent = ref.component("ao_control")
    visibility = "internal"
    title = "Standalone Go Operator CLI (ao)"
    statement = "Thin operator HTTP/SSE/WS/stdio CLI client (login, goal, inbox, spec-prs, usage, approve/reject, attach, session, auth, acp-proxy, and mcp-serve) talking strictly to control_api and OIDC IdP over the wire."
    runtime = "go_cli"
    uses = [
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

ext.Module("ao_control_cli") {
    parent = ref.component("ao_control")
    visibility = "internal"
    title = "Unified Control-Plane Binary (ao-control)"
    statement = "Modular-monolith composition binary uniting control (:8793), pure egress (:7691), and ACP gateway (:7692) roles via --role=all|control|egress|acp, with pre-flag egress.CredentialCommand and probe fast-paths."
    runtime = "go_binary"
    implements = [
        ref.interface("control_api"),
        ref.interface("egress_proxy"),
        ref.interface("acp_tunnel"),
    ]
    uses = [
        ael.Use(ref.component("api_domain")) { purpose = "Compose canonical domain types and RBAC role definitions across control-plane handlers and adapters." }
        ael.Use(ref.component("api_store")) { purpose = "Open CNPG Postgres or SQLite store, run embedded migrations, and run PlanSyncer in control/all roles." }
        ael.Use(ref.component("api_http")) { purpose = "Mount auth, work ledger, forge sync, projects graph, remote tasks, ao, egress, MCP, interactive sessions, provider auth, and ACP WebSocket routes." }
        ael.Use(ref.component("cp_egress")) { purpose = "Run pure egress gate and credential helper fast-path in egress/all roles." }
        ael.Use(ref.component("acp_gateway")) { purpose = "Run ACP provider gateway in acp/all roles." }
        ael.Use(ref.component("romcp")) { purpose = "Mount read-only observability, cluster, and factory-state MCP servers in control/all roles." }
        ael.Use(ref.component("workstream_dispatch")) { purpose = "Mount /v1/events/intake and /mcp/workstream wired to durable api_store HITL approvals in control/all roles." }
        ael.Use(ref.component("attempt_tokens")) { purpose = "Mount /api/v1/tokens/* attempt token service and wire in-process egress introspection in all role." }
        ael.Use(ref.component("bundle_store")) { purpose = "Mount /api/v1/bundles/* and /api/v1/checkpoints/* storage handlers in control/all roles." }
        ael.Use(ref.component("ci_rehearsal")) { purpose = "Mount /api/v1/ci/rehearse trigger and optional outbound PR poller in control/all roles." }
        ael.Use(ref.component("story_dispatcher")) { purpose = "Mount /api/v1/dispatcher/* RBAC-approved story dispatcher in control/all roles." }
        ael.Use(ref.component("files_policy")) { purpose = "Load files-policy.json and wire workspace binding validation and WebDAV capability grants." }
        ael.Use(ref.component("web_ui")) { purpose = "Serve embedded pruned Svelte SPA fallback handler at / in control/all roles." }
        ael.Use(ref.component("billing")) { purpose = "Share canonical billing types across egress and ACP in-process adapters." }
        ael.Use(ref.component("workclass_policy")) { purpose = "Load canonical workclasses.json overlay fail-closed across control and egress roles." }
        ael.Use(ref.component("openspec")) { purpose = "Support declarative spec-store validation and PlanSync import." }
        ael.Use(ref.component("cnpg")) { purpose = "Connect control/all roles to CNPG PostgreSQL via api_store." }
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
    owns = [impl.glob("control-plane/internal/billing/**")]
}

impl.Bind(ref.component("api_domain")) {
    owns = [impl.glob("control-plane/internal/api/domain/**")]
}

impl.Bind(ref.component("api_store")) {
    owns = [impl.glob("control-plane/internal/api/store/**")]
}

impl.Bind(ref.component("api_http")) {
    owns = [impl.glob("control-plane/internal/api/http/**")]
}

impl.Bind(ref.component("attempt_tokens")) {
    owns = [impl.glob("control-plane/internal/tokens/**")]
}

impl.Bind(ref.component("bundle_store")) {
    owns = [impl.glob("control-plane/internal/bundles/**")]
}

impl.Bind(ref.component("ci_rehearsal")) {
    owns = [impl.glob("control-plane/internal/cirehearsal/**")]
}

impl.Bind(ref.component("files_policy")) {
    owns = [impl.glob("control-plane/internal/filespolicy/**")]
}

impl.Bind(ref.component("story_dispatcher")) {
    owns = [impl.glob("control-plane/internal/dispatcher/**")]
}

impl.Bind(ref.component("web_ui")) {
    owns = [impl.glob("control-plane/internal/web_ui/**")]
}
impl.Bind(ref.component("cp_egress")) {
    owns = [
        impl.glob("control-plane/internal/egress/**"),
        impl.glob("control-plane/cmd/cp-egress/**"),
    ]
}

impl.Bind(ref.component("acp_gateway")) {
    owns = [
        impl.glob("control-plane/internal/acpgateway/**"),
        impl.glob("control-plane/internal/acpclient/**"),
        impl.glob("control-plane/cmd/acp-gateway/**"),
        impl.glob("control-plane/cmd/acp-gateway-relay/**"),
    ]
    code = [impl.symbol("Gateway::ServeHTTP", file="control-plane/internal/acpgateway/gateway.go")]
}

impl.Bind(ref.component("workstream_dispatch")) {
    owns = [impl.glob("control-plane/internal/workstream/**")]
}

impl.Bind(ref.component("romcp")) {
    owns = [impl.glob("control-plane/internal/romcp/**")]
}

impl.Bind(ref.component("channel_adapters")) {
    owns = [
        impl.glob("control-plane/internal/intake/**"),
        impl.glob("control-plane/cmd/workstream-intake/**"),
    ]
}

impl.Bind(ref.component("cp_legacy_compose")) {
    owns = [
        impl.glob("control-plane/cmd/cpctl/**"),
        impl.glob("control-plane/cmd/cp-probe/**"),
        impl.glob("control-plane/internal/compose/**"),
        impl.glob("control-plane/internal/home/**"),
        impl.glob("control-plane/internal/pki/**"),
        impl.glob("control-plane/internal/pomerium/**"),
        impl.glob("control-plane/internal/workers/**"),
        impl.glob("control-plane/livetest/**"),
    ]
}

impl.Bind(ref.component("ao_cli")) {
    owns = [
        impl.glob("control-plane/cmd/ao/**"),
        impl.glob("control-plane/internal/aocli/**"),
    ]
}

impl.Bind(ref.component("ao_control_cli")) {
    owns = [impl.glob("control-plane/cmd/ao-control/**")]
}
