import ael
import ael.ref
import ael.impl
import ext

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

ael.Component("forge_and_specs") {
    external = True
    title = "Forges & Signed Spec Store"
    statement = "GitHub/Forgejo repositories and SSH-signed Git approval decisions in the deployment's spec store."
}

# ============================================================================
# Cross-Boundary Interfaces
# ============================================================================

ael.Interface("control_api") {
    title = "Control-Plane HTTP, MCP & SSE API"
    statement = "Single authenticated API surface for workstream dispatch, interactive sessions, alert intake, read-only MCPs (romcp), and runtime state."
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

# ============================================================================
# Top-Level Deployables & Shared Libraries (ext.Deployable / ext.Library)
# ============================================================================

ext.Deployable("ao_control") {
    title = "AO Control Plane (Go)"
    statement = "Target lean modular-monolith Go control plane uniting API, romcp, ACP gateway, workclass policy, and egress metering, with optional --role isolation."
    placement = "control_plane"
    binary = "ao-control"
    roles = ["all", "control", "egress"]
    runtime = "go_single_binary"
    implements = [
        ref.interface("control_api"),
        ref.interface("egress_proxy"),
        ref.interface("acp_tunnel"),
    ]
    uses = [
        ael.Use(ref.component("hatchet")) { via = [ref.interface("hatchet_grpc")], purpose = "Trigger and manage durable Hatchet workflows." }
        ael.Use(ref.component("cnpg")) { purpose = "Persist runtime Workstream, Session, and Escalation state." }
        ael.Use(ref.component("nono")) { via = [ref.interface("nono_proxy")], purpose = "Delegate credential injection exclusively from the egress module." }
        ael.Use(ref.component("openobserve")) { purpose = "Export OTLP telemetry and query alerts/metrics via romcp." }
        ael.Use(ref.component("forge_and_specs")) { purpose = "Read SSH-signed Git approvals and sync PR delivery state." }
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
        ael.Forbid(ref.component("workbench")) {
            reason = "Go control plane never depends on transitional Python workbench."
        }
    ]
}

ext.Deployable("worker_daemon") {
    title = "Unified Worker Daemon (Go)"
    statement = "Single capability-advertising Go worker binary deployed across any worker inventory (bare-metal/VM hosts and in-cluster gVisor pools)."
    placement = "worker_host"
    binary = "worker-daemon"
    runtime = "go_single_binary"
    preserves = [ref.invariant("worker_capability_admission")]
    uses = [
        ael.Use(ref.component("pomerium")) { purpose = "Authenticate outbound mTLS connections from remote worker hosts." }
        ael.Use(ref.component("hatchet")) { via = [ref.interface("hatchet_grpc")], purpose = "Register capabilities/packs/baselines and execute durable workflow steps." }
        ael.Use(ref.component("ao_control")) {
            via = [ref.interface("control_api"), ref.interface("egress_proxy"), ref.interface("acp_tunnel")]
            purpose = "Route sandbox egress, ACP tunnels, and romcp/spawn calls to ao-control."
        }
        ael.Use(ref.component("org_context")) { via = [ref.interface("org_context_mcp")], purpose = "Optional agent knowledge retrieval when enabled." }
        ael.Use(ref.component("forge_and_specs")) { purpose = "Verify signed Git approvals and push branches/PRs via egress." }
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
    forbids = [
        ael.Forbid(ref.component("ao_control")) { reason = "Build tool never imports control-plane packages." }
        ael.Forbid(ref.component("worker_daemon")) { reason = "Build tool never imports worker-daemon packages." }
    ]
}

ext.Library("planlib") {
    title = "Planlib (OpenSpec & Signed-Decision Library)"
    statement = "Pure OpenSpec, plan.yaml DAG, and SSH-signed Git approval decision library (scheduled for Go port so ao-control and worker-daemon share it in-process)."
    runtime = "python_package_porting_to_go"
    preserves = [ref.invariant("signed_git_approvals_authoritative")]
    uses = [
        ael.Use(ref.component("forge_and_specs")) { purpose = "Validate OpenSpec changes and SSH-signed Git decision commits." }
    ]
    forbids = [
        ael.Forbid(ref.component("workbench")) {
            reason = "planlib is a standalone library and must never import workbench."
        }
        ael.Forbid(ref.component("org_context")) {
            reason = "planlib has zero coupling to optional org-context."
        }
        ael.Forbid(ref.component("hatchet")) {
            reason = "planlib is pure spec/decision logic with no orchestrator coupling."
        }
    ]
}

ext.Deployable("workbench") {
    title = "Workbench UI (Transitional / Frozen)"
    statement = "Transitional Python/Svelte operator UI and thin client; frozen from absorbing new control-plane APIs or policy evaluators until embedded into Go ao-control."
    placement = "transitional"
    binary = "workbench"
    runtime = "python_fastapi_and_svelte"
    preserves = [ref.invariant("worker_capability_admission")]
    uses = [
        ael.Use(ref.component("planlib")) { purpose = "Render OpenSpec graphs, validations, and signed Git decisions." }
        ael.Use(ref.component("ao_control")) { via = [ref.interface("control_api")], purpose = "Consume control-plane endpoints while backend APIs migrate into Go ao-control." }
    ]
    forbids = [
        ael.Forbid(ref.component("org_context")) {
            reason = "workbench never imports optional org-context directly."
        }
        ael.Forbid(ref.component("nono")) {
            reason = "workbench never touches credential proxies directly."
        }
    ]
}

ext.Deployable("org_context") {
    title = "Org Context (Optional Pluggable MCP)"
    statement = "Optional, cleanly isolated MCP knowledge retrieval service (pgvector + FTS); replaceable by any standard MCP knowledge server."
    placement = "optional_edge"
    binary = "org-context"
    runtime = "python_service"
    implements = [ref.interface("org_context_mcp")]
    uses = [
        ael.Use(ref.component("cnpg")) { purpose = "Store pgvector embeddings and FTS index." }
        ael.Use(ref.component("ao_control")) { via = [ref.interface("egress_proxy")], purpose = "Call embedding model alias through egress metering." }
    ]
    forbids = [
        ael.Forbid(ref.component("workbench")) { reason = "org-context has zero coupling to workbench." }
        ael.Forbid(ref.component("planlib")) { reason = "org-context has zero coupling to planlib." }
        ael.Forbid(ref.component("hatchet")) { reason = "org-context is stateless retrieval/indexing with no orchestrator coupling." }
    ]
}

ext.Deployable("repo_tooling") {
    title = "Deploy Kit, Live Proofs & Repo Scripts"
    statement = "Deployment helpers, live-proof harnesses, dev scripts, and CI automation supporting the repository."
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
    scope = [ref.component("ao_control"), ref.component("worker_daemon"), ref.component("workbench"), ref.component("planlib")]
}

ael.Invariant("workclass_fail_closed") {
    title = "WorkClass Policy Fails Closed"
    statement = "Invalid workclasses.json overlays, unauthorized callers, protected_paths violations, or budget overruns are refused fail-closed before execution."
    category = "security"
    scope = [ref.component("workclass_policy"), ref.component("workstream_dispatch")]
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
    scope = [ref.component("worker_daemon"), ref.component("workbench")]
}

ael.Invariant("signed_git_approvals_authoritative") {
    title = "Signed Git Decisions Are Authoritative"
    statement = "Unsigned or unregistered approval commits never count as story approval; authoritative approvals live strictly as SSH-signed Git commits."
    category = "security"
    scope = [ref.component("planlib")]
}

# ============================================================================
# Core States & End-to-End Flows
# ============================================================================

ael.State(ref.component("planlib"), "plan_spec") {
    title = "Changes, Stories & Acceptance Criteria"
    statement = "Declarative OpenSpec changes, ordered stories, target repositories, and acceptance criteria stored in Git."
    form = "store"
    persistence = "replicated"
    access = "shared_read"
    concurrency = "mvcc"
}

ael.State(ref.component("planlib"), "signed_plan_decisions") {
    title = "Signed Git Decision Commits"
    statement = "Authoritative human story approvals stored as SSH-signed commits in the spec store."
    form = "log"
    persistence = "replicated"
    access = "shared_read"
    concurrency = "append_only"
    preserves = [ref.invariant("signed_git_approvals_authoritative")]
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
        ael.Step(ref.component("cp_egress")) { action = "Enforce egress allowlist, meter LLM tokens/quotas, and emit OTLP telemetry." }
        ael.Step(ref.component("nono")) { action = "Inject real forge/provider credentials at the final hop outside the sandbox." }
    ]
}

# ============================================================================
# Architectural Decisions & Rejected Alternatives
# ============================================================================

ael.Decision("lean_modular_monolith_control_plane") {
    title = "Single Lean Go Control-Plane Deployable with Strict Module Boundaries"
    statement = "Consolidate control-plane modules (API, romcp, acp_gateway, egress, embedded Svelte UI) into one lean Go binary (ao-control) enforced by AEL Module boundaries, with optional --role=egress|control isolation."
    rationale = "Minimizes RAM, operational fragility, and K8s coupling for redistributable single-box and homelab installs while preserving zero-shared-memory blast-radius isolation via --role."
    governs = [ref.component("ao_control"), ref.component("cp_egress"), ref.component("acp_gateway"), ref.component("workstream_dispatch"), ref.component("romcp")]
    rejected_alternatives = {
        microservice_sprawl = "Running separate Deployments for cp-api, cp-egress, acp-gateway, romcp, workbench, and steward-worker multiplies RAM, NetworkPolicies, and K8s operational complexity."
        tangled_monolith = "Collapsing processes without strict AEL-enforced Module boundaries allows egress, DB rows, and wire DTOs to leak across layers."
    }
}

ael.Decision("single_orchestrator_hatchet") {
    title = "Hatchet as Single Durable Orchestrator (Retire Sortie)"
    statement = "All autonomous engineering stories, stewards, interactive leases, and warm-vm CI run through Hatchet; Sortie is frozen and retired once Gate 3 cutover completes."
    rationale = "Running Sortie and Hatchet side-by-side splits scheduling, resource accounting, and session lifecycle across two orchestrators."
    governs = [ref.component("hatchet"), ref.component("worker_daemon"), ref.component("ao_control")]
    rejected_alternatives = {
        dual_sortie_and_hatchet = "Maintaining a frozen 470-commit SQLite Sortie fork alongside Hatchet duplicates dispatch, leasing, and retry loops."
    }
}

ael.Decision("single_worker_binary") {
    title = "Single Unified Capability-Advertising Worker Daemon"
    statement = "All worker inventory hosts (bare-metal/VM hosts and in-cluster gVisor pools) run one worker-daemon binary advertising capabilities, packs, and warm baselines."
    rationale = "Separate runner daemons cause split-brain resource accounting, unadvertised pack faults, and host-pinned bottlenecks."
    governs = [ref.component("worker_daemon"), ref.component("worker_steward_legacy")]
    rejected_alternatives = {
        separate_steward_worker_binary = "cmd/steward-worker was split out solely to dodge an overnight merge conflict and must fold back into worker-daemon."
        self_hosted_gha_runners = "Standalone self-hosted CI runners bypass worker-daemon PSI/headroom gating and serialize CI outside the worker inventory."
        hardcoded_host_pinning = "Routing jobs to hardcoded hostnames breaks portability across arbitrary user deployments and leaves other capable inventory workers idle."
    }
}

ael.Decision("pure_go_core_libraries") {
    title = "Pure-Go Core Libraries (workclass_policy, planlib) & Frozen Python Workbench"
    statement = "workclass_policy and planlib become shared canonical Go libraries linked into ao-control and worker-daemon; transitional Python workbench is frozen from absorbing new control-plane or policy logic."
    rationale = "Eliminates three diverging workclasses.json evaluators across Go/Python, fixes worker-daemon's broken PlanStore mock drift, and removes the Python runtime from ao core."
    governs = [ref.component("workclass_policy"), ref.component("planlib"), ref.component("workbench")]
    rejected_alternatives = {
        python_policy_evaluator = "Re-implementing workclasses.json in workbench/mcp_remote.py drifts from Go control-plane rules."
        per_module_workclass_copy = "Copying workclass or plan-store parsers into worker-daemon causes silent divergence from control-plane."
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

# ============================================================================
# Top-Level Code Ownership & Verifier Bindings
# ============================================================================

impl.Bind(ref.component("acp_broker")) {
    owns = [impl.glob("acp-broker/**")]
}

impl.Bind(ref.component("smol_builder")) {
    owns = [impl.glob("smol-builder/**")]
}

impl.Bind(ref.component("planlib")) {
    owns = [impl.glob("workbench/src/planlib/**")]
    code = [impl.symbol("validate", file="workbench/src/planlib/validate.py")]
}

impl.Bind(ref.component("workbench")) {
    owns = [
        impl.glob("workbench/src/workbench/**"),
        impl.glob("workbench/frontend/**"),
        impl.glob("workbench/hatch_build.py"),
        impl.glob("workbench/scripts/**"),
    ]
    code = [impl.symbol("create_app", file="workbench/src/workbench/app.py")]
}

impl.Bind(ref.component("org_context")) {
    owns = [impl.glob("org-context/**")]
}

impl.Bind(ref.component("repo_tooling")) {
    owns = [
        impl.glob("deploy/**"),
        impl.glob("dev/**"),
        impl.glob(".github/**"),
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
        impl.symbol("test_capability_routing_nested_vs_lightweight"),
    ]
}

impl.Bind(ref.invariant("signed_git_approvals_authoritative")) {
    verified_by = [
        impl.symbol("test_an_unsigned_or_unregistered_approval_does_not_count"),
    ]
}
