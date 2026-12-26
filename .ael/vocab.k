"""Layer 0 Canonical Glossary & Complete Multi-Tenant Domain Data Graph for Agentic Orchestration (ao).

Defines:
1. Canonical platform concepts (`onto.Term`, `term_kind = "concept"`) with scoped `avoid` anti-drift lists.
2. Multi-tenant & persistence traits (`tenant_scoped`, `system_scoped`, `rls_enforced`).
3. Complete inventory of all Global/System (`system_registry`) and Per-Tenant (`tenant_ledger`)
   domain models (`onto.Datum`) mapped to `api_domain`, `api_store_system`, and `api_store_tenant`.
"""
import ael
import ael.ref
import onto
import arch_packs.data.data_triad as triad

# ============================================================================
# 1. Multi-Tenant & Persistence Composable Traits
# ============================================================================

tenant_scoped = onto.Trait("tenant_scoped") {
    pack = "ao.multi_tenant"
    title = "Tenant-Scoped Isolation"
    statement = "Data or repository scoped strictly to a verified non-empty domain.TenantID with composite (tenant_id, id) keys."
    applies_to = ["data", "behavior", "contract"]
}

rls_enforced = onto.Trait("rls_enforced") {
    pack = "ao.multi_tenant"
    title = "PostgreSQL FORCE ROW LEVEL SECURITY Enforced"
    statement = "Table protected by PostgreSQL FORCE ROW LEVEL SECURITY matching transaction-local `app.tenant_id` in addition to SQL WHERE tenant_id predicates."
    applies_to = ["data"]
    implies = [onto.trait_ref("tenant_scoped"), onto.trait_ref("has_disk_format")]
}

system_scoped = onto.Trait("system_scoped") {
    pack = "ao.multi_tenant"
    title = "Global / Internal System Scope"
    statement = "Platform-level registry or pre-auth lookup data accessed strictly through Store.System (SystemRepos), never mixed into tenant-scoped Repos."
    applies_to = ["data", "behavior"]
}

hatchet_backed = onto.Trait("hatchet_backed") {
    pack = "ao.runtime"
    title = "Hatchet-Backed Runtime State"
    statement = "Authoritative state maintained by the Hatchet durable orchestrator (worker registry, scheduled runs, leases, and retries) rather than PostgreSQL tables owned by ao-control."
    applies_to = ["data"]
    implies = [onto.trait_ref("has_data_class"), onto.trait_ref("has_wire_format")]
}

config_backed = onto.Trait("config_backed") {
    pack = "ao.runtime"
    title = "Declarative Config-Backed"
    statement = "Loaded from versioned YAML/JSON configuration files or presets rather than a mutable SQL table."
    applies_to = ["data"]
    implies = [onto.trait_ref("has_data_class")]
}

ephemeral_runtime = onto.Trait("ephemeral_runtime") {
    pack = "ao.runtime"
    title = "Ephemeral Runtime State"
    statement = "Short-lived live execution, sandbox, mount, or hydrated credential state that exists only for the lifetime of an active run or lease."
    applies_to = ["data"]
    implies = [onto.trait_ref("has_data_class")]
}

object_store_backed = onto.Trait("object_store_backed") {
    pack = "ao.runtime"
    title = "Object / Artifact Store-Backed"
    statement = "Binary or archive artifact persisted in S3/MinIO, OCI registry, or shared bundle filesystem storage (tenant-prefixed when tenant_scoped)."
    applies_to = ["data"]
    implies = [onto.trait_ref("has_data_class")]
}

git_backed = onto.Trait("git_backed") {
    pack = "ao.runtime"
    title = "Git-Backed Declarative Spec"
    statement = "Versioned in Git repositories and protected natively by branch rulesets and CODEOWNERS."
    applies_to = ["data"]
    implies = [onto.trait_ref("has_data_class")]
}

journal_backed = onto.Trait("journal_backed") {
    pack = "ao.runtime"
    title = "Append-Only Journal-Backed"
    statement = "Persisted as a portable append-only event stream/journal outside the control-plane SQL ledger."
    applies_to = ["data"]
    implies = [onto.trait_ref("has_data_class")]
}

vector_store_backed = onto.Trait("vector_store_backed") {
    pack = "ao.runtime"
    title = "Optional pgvector + FTS Store-Backed"
    statement = "Stored in the optional pluggable org-context pgvector + FTS index (tenant-partitioned when enabled)."
    applies_to = ["data"]
    implies = [onto.trait_ref("has_data_class")]
}

telemetry_backed = onto.Trait("telemetry_backed") {
    pack = "ao.runtime"
    title = "OTel / OpenObserve Telemetry-Backed"
    statement = "Exported over OTLP/HTTP into OpenObserve as structured trace spans, metrics, and turn attribution."
    applies_to = ["data"]
    implies = [onto.trait_ref("has_data_class"), onto.trait_ref("has_wire_format")]
}

# ============================================================================
# 2. Canonical Platform Concepts (`term_kind = "concept"`)
# ============================================================================

onto.Term("tenant_isolation") {
    title = "Tenant Data Isolation"
    statement = "Defense-in-depth separation of company data enforced simultaneously by verified Principal.TenantID, unexported Repos.tenantID, SQL WHERE tenant_id predicates, composite (tenant_id, id) keys, and PostgreSQL FORCE ROW LEVEL SECURITY."
    avoid = ["shared_bucket", "implicit_tenant", "unscoped_query"]
    scope = [ref.component("api_http"), ref.component("api_store_tenant"), ref.component("api_store_system")]
}

onto.Term("uow_transaction") {
    title = "Unit-of-Work Transaction Scope"
    statement = "Single transaction boundary opened by Store.Read or Store.WithTx over a shared DBTX (*sql.DB or *sql.Tx) so per-entity repositories commit or roll back atomically without ever calling BeginTx themselves."
    avoid = ["inline_begin_tx", "global_db", "ambient_session"]
    scope = [ref.component("api_store_system"), ref.component("api_store_tenant"), ref.component("api_http")]
}

onto.Term("capability_admission") {
    title = "Capability-Gated Worker Admission"
    statement = "Scheduling work strictly onto inventory workers advertising matching orthogonal capabilities, packs, baselines, and PSI headroom rather than hardcoded hostnames."
    avoid = ["host_pinning", "static_machine_list"]
    scope = [ref.component("worker_daemon"), ref.component("ao_control")]
}

onto.Term("boundary_proposal") {
    title = "Two-Stage Boundary Proposal"
    statement = "Tool-agnostic Stage 1 architecture/specification PR reviewed and approved by CODEOWNERS before Stage 2 implementation PRs execute."
    avoid = ["inline_spec_bypass", "self_approved_boundary"]
    scope = [ref.component("api_domain"), ref.component("api_http"), ref.component("ao_cli")]
}

# ============================================================================
# 3. Global / Internal System Domain Models (`SystemRepos` -> `system_registry`)
# ============================================================================

onto.Datum("schema_migration") {
    title = "Schema Migration Record"
    statement = "Applied versioned SQL migration entry recorded in schema_migrations by Store.Migrate."
    avoid = ["ddl_flag", "db_version_blob"]
    owner = ref.component("api_store_system")
    state = ref.component("api_store_system").state("system_registry")
    roles = [onto.arch_ref("domain_datum")]
    traits = [onto.trait_ref("system_scoped"), onto.trait_ref("has_disk_format"), onto.trait_ref("append_only")]
    overrides = { has_disk_format = { table = "schema_migrations" } }
}

onto.Datum("tenant") {
    title = "Tenant (Company)"
    statement = "Isolated company/organization account (`id`, `slug`, `name`, `status`) serving as the root isolation key for all tenant-owned ledger rows."
    avoid = ["workspace_org", "customer_bucket", "account_blob"]
    owner = ref.component("api_domain")
    state = ref.component("api_store_system").state("system_registry")
    roles = [onto.arch_ref("domain_datum")]
    patterns = [onto.pat_ref("canonical_triad")]
    traits = [onto.trait_ref("system_scoped")]
    overrides = { has_disk_format = { table = "tenants" } }
}

onto.Datum("tenant_membership") {
    title = "Tenant Membership"
    statement = "Authoritative mapping from a verified OIDC `(issuer, subject)` identity to a `Tenant` and company-scoped RBAC roles."
    avoid = ["user_org_link", "role_cache"]
    owner = ref.component("api_domain")
    state = ref.component("api_store_system").state("system_registry")
    roles = [onto.arch_ref("domain_datum")]
    patterns = [onto.pat_ref("canonical_triad")]
    traits = [onto.trait_ref("system_scoped")]
    relates = [
        onto.Relation { verb = "belongs_to", target = onto.datum_ref("tenant"), cardinality = "1" }
        onto.Relation { verb = "grants_context_to", target = onto.datum_ref("principal"), cardinality = "1" }
    ]
    overrides = { has_disk_format = { table = "tenant_memberships" } }
}

onto.Datum("control_token") {
    title = "Control / Attempt Token"
    statement = "SHA-256 hashed active attempt or interactive session token introspected globally by `token_hash` before tenant context is known, carrying `tenant_id NOT NULL` for tenant-bound lifecycle and revocation."
    avoid = ["raw_bearer", "shared_secret_row"]
    owner = ref.component("attempt_tokens")
    state = ref.component("api_store_system").state("system_registry")
    roles = [onto.arch_ref("domain_datum")]
    traits = [onto.trait_ref("system_scoped"), onto.trait_ref("has_data_class"), onto.trait_ref("has_disk_format")]
    relates = [
        onto.Relation { verb = "belongs_to", target = onto.datum_ref("tenant"), cardinality = "1" }
    ]
    overrides = { has_disk_format = { table = "control_tokens" } }
}

# ============================================================================
# 4. Non-Persisted Auth & Contract Domain Models (`api_domain`)
# ============================================================================

onto.Datum("principal") {
    title = "Principal"
    statement = "Authenticated human or service identity carrying verified `TenantID`, RBAC roles (`operator`/`planner`/`approver`), groups, auth method, and MFA/AMR claims (never persisted as an entity table)."
    avoid = ["caller_bag", "raw_claims_map"]
    owner = ref.component("api_domain")
    roles = [onto.arch_ref("domain_datum")]
    traits = [onto.trait_ref("tenant_scoped"), onto.trait_ref("has_data_class"), onto.trait_ref("has_wire_format")]
    relates = [
        onto.Relation { verb = "belongs_to", target = onto.datum_ref("tenant"), cardinality = "1" }
    ]
}

onto.Datum("boundary_proposal_review") {
    title = "Boundary Proposal Review"
    statement = "Tool-agnostic Stage 1 boundary-proposal review summary surfacing PR URL, touched proposal paths, breaking flag, and waiting Stage 2 stories."
    avoid = ["ael_review_blob", "spec_pr_raw"]
    owner = ref.component("api_domain")
    roles = [onto.arch_ref("domain_datum")]
    traits = [onto.trait_ref("tenant_scoped"), onto.trait_ref("has_data_class"), onto.trait_ref("has_wire_format")]
}

# ============================================================================
# 5. Per-Tenant PostgreSQL Domain Models (`Repos` -> `tenant_ledger`, RLS)
# ============================================================================

# --- CatalogRepo (`006_domain_entities.sql` + `007_immutability_and_runtime_wiring.sql`) ---

onto.Datum("project") {
    title = "Project"
    statement = "Tenant-owned organizational grouping anchoring Repositories, planning stores, Epics, Workstreams, and optional Knowledge Corpus."
    avoid = ["project_string", "workspace_slug"]
    owner = ref.component("api_domain")
    state = ref.component("api_store_tenant").state("tenant_ledger")
    roles = [onto.arch_ref("domain_datum")]
    patterns = [onto.pat_ref("canonical_triad")]
    traits = [onto.trait_ref("rls_enforced")]
    relates = [
        onto.Relation { verb = "belongs_to", target = onto.datum_ref("tenant"), cardinality = "1" }
        onto.Relation { verb = "has_many", target = onto.datum_ref("repository"), cardinality = "0..*" }
        onto.Relation { verb = "has_many", target = onto.datum_ref("epic"), cardinality = "0..*" }
    ]
    overrides = { has_disk_format = { table = "projects", pk = "(tenant_id, id)" } }
}

onto.Datum("repository") {
    title = "Repository"
    statement = "Tenant-owned GitHub or Forgejo repository binding (forge installation, owner/name, default branch) resolving inbound webhooks to TenantID and anchoring ForgeSyncState and PlanSpecs."
    avoid = ["repo_url_string", "unscoped_repo"]
    owner = ref.component("api_domain")
    state = ref.component("api_store_tenant").state("tenant_ledger")
    roles = [onto.arch_ref("domain_datum")]
    patterns = [onto.pat_ref("canonical_triad")]
    traits = [onto.trait_ref("rls_enforced")]
    relates = [
        onto.Relation { verb = "belongs_to", target = onto.datum_ref("tenant"), cardinality = "1" }
        onto.Relation { verb = "belongs_to", target = onto.datum_ref("project"), cardinality = "1" }
    ]
    overrides = { has_disk_format = { table = "repositories", pk = "(tenant_id, id)" } }
}

onto.Datum("work_class") {
    title = "WorkClass Policy"
    statement = "Tenant-scoped database-backed execution policy (inheriting built-in pkg/workclass presets with fail-closed mandatoryProtectedPaths union) defining scope, pre_execute and ship gates, concurrency, and spend budgets."
    avoid = ["job_type", "permission_bag", "ad_hoc_policy"]
    owner = ref.component("workclass_policy")
    state = ref.component("api_store_tenant").state("tenant_ledger")
    roles = [onto.arch_ref("domain_datum")]
    patterns = [onto.pat_ref("canonical_triad")]
    traits = [onto.trait_ref("rls_enforced")]
    relates = [
        onto.Relation { verb = "belongs_to", target = onto.datum_ref("tenant"), cardinality = "1" }
    ]
    overrides = { has_disk_format = { table = "workclasses", pk = "(tenant_id, id)" } }
}

# --- WorkRepo (`003_work_and_approvals.sql`) ---

onto.Datum("epic") {
    title = "Epic"
    statement = "Top-level tenant-scoped planning unit grouping a DAG of Stories delivered across one or more repositories."
    avoid = ["initiative", "project_plan"]
    owner = ref.component("api_domain")
    state = ref.component("api_store_tenant").state("tenant_ledger")
    roles = [onto.arch_ref("domain_datum")]
    patterns = [onto.pat_ref("canonical_triad")]
    traits = [onto.trait_ref("rls_enforced")]
    relates = [
        onto.Relation { verb = "belongs_to", target = onto.datum_ref("tenant"), cardinality = "1" }
        onto.Relation { verb = "belongs_to", target = onto.datum_ref("project"), cardinality = "1" }
        onto.Relation { verb = "has_many", target = onto.datum_ref("story"), cardinality = "0..*" }
    ]
    overrides = { has_disk_format = { table = "epics", pk = "(tenant_id, id)" } }
}

onto.Datum("story") {
    title = "Story"
    statement = "Reviewable unit of engineering work within an Epic dispatched to workers after RBAC approval and WorkClass admission."
    avoid = ["ticket", "task_row", "issue_record"]
    owner = ref.component("api_domain")
    state = ref.component("api_store_tenant").state("tenant_ledger")
    roles = [onto.arch_ref("domain_datum")]
    patterns = [onto.pat_ref("canonical_triad")]
    traits = [onto.trait_ref("rls_enforced")]
    relates = [
        onto.Relation { verb = "belongs_to", target = onto.datum_ref("tenant"), cardinality = "1" }
        onto.Relation { verb = "belongs_to", target = onto.datum_ref("epic"), cardinality = "1" }
        onto.Relation { verb = "has_many", target = onto.datum_ref("approval_record"), cardinality = "0..*" }
        onto.Relation { verb = "depends_on", target = onto.datum_ref("story_dependency"), cardinality = "0..*" }
    ]
    overrides = { has_disk_format = { table = "stories", pk = "(tenant_id, id)" } }
}

onto.Datum("story_dependency") {
    title = "Story Dependency"
    statement = "Directed DAG edge linking two Stories within the same tenant (`(tenant_id, story_id, depends_on_id)`)."
    avoid = ["task_link", "blocker_row"]
    owner = ref.component("api_domain")
    state = ref.component("api_store_tenant").state("tenant_ledger")
    roles = [onto.arch_ref("domain_datum")]
    traits = [onto.trait_ref("rls_enforced"), onto.trait_ref("has_data_class"), onto.trait_ref("has_disk_format")]
    relates = [
        onto.Relation { verb = "belongs_to", target = onto.datum_ref("story"), cardinality = "1" }
    ]
    overrides = { has_disk_format = { table = "story_dependencies", pk = "(tenant_id, story_id, depends_on_id)" } }
}

# --- ApprovalRepo (`003_work_and_approvals.sql` + `001_execution_state.sql`) ---

onto.Datum("approval_record") {
    title = "Approval Record"
    statement = "Immutable, append-only RBAC-authenticated human approval or rejection decision recording principal, role, and MFA claims."
    avoid = ["signoff_row", "mutable_approval"]
    owner = ref.component("api_domain")
    state = ref.component("api_store_tenant").state("tenant_ledger")
    roles = [onto.arch_ref("domain_datum")]
    patterns = [onto.pat_ref("canonical_triad")]
    traits = [onto.trait_ref("rls_enforced"), onto.trait_ref("append_only")]
    relates = [
        onto.Relation { verb = "belongs_to", target = onto.datum_ref("tenant"), cardinality = "1" }
        onto.Relation { verb = "decided_by", target = onto.datum_ref("principal"), cardinality = "1" }
        onto.Relation { verb = "approves", target = onto.datum_ref("story"), cardinality = "0..1" }
    ]
    overrides = { has_disk_format = { table = "approval_audit", pk = "(tenant_id, id)" } }
}

onto.Datum("hitl_approval") {
    title = "HITL Approval"
    statement = "Durable human-in-the-loop gate approval request and settlement record persisted for Hatchet waits."
    avoid = ["manual_wait", "gate_flag"]
    owner = ref.component("api_domain")
    state = ref.component("api_store_tenant").state("tenant_ledger")
    roles = [onto.arch_ref("domain_datum")]
    patterns = [onto.pat_ref("canonical_triad")]
    traits = [onto.trait_ref("rls_enforced")]
    relates = [
        onto.Relation { verb = "belongs_to", target = onto.datum_ref("tenant"), cardinality = "1" }
        onto.Relation { verb = "decided_by", target = onto.datum_ref("principal"), cardinality = "0..1" }
    ]
    overrides = { has_disk_format = { table = "hitl_approvals", pk = "(tenant_id, id)" } }
}

onto.Datum("gate_audit") {
    title = "Gate Audit Entry"
    statement = "Immutable append-only audit entry recording HITL and WorkClass gate resolutions."
    avoid = ["gate_log_row", "mutable_gate_audit"]
    owner = ref.component("api_domain")
    state = ref.component("api_store_tenant").state("tenant_ledger")
    roles = [onto.arch_ref("domain_datum")]
    patterns = [onto.pat_ref("canonical_triad")]
    traits = [onto.trait_ref("rls_enforced"), onto.trait_ref("append_only")]
    relates = [
        onto.Relation { verb = "belongs_to", target = onto.datum_ref("tenant"), cardinality = "1" }
    ]
    overrides = { has_disk_format = { table = "ao_gate_audit", pk = "(tenant_id, id)" } }
}

# --- ExecutionRepo (`001_execution_state.sql` + `005_multi_tenant.sql`) ---

onto.Datum("workstream_flow") {
    title = "Workstream Flow"
    statement = "Built-in or tenant-defined workflow template (e.g. bugfix, feature_dev, customer_support, content_creation, or custom) defining the ordered stages, gates, WorkClass policies, and deliverable adapters a Workstream traverses."
    avoid = ["hardcoded_kind", "static_pipeline_enum"]
    owner = ref.component("api_domain")
    state = ref.component("api_store_tenant").state("tenant_ledger")
    roles = [onto.arch_ref("domain_datum")]
    patterns = [onto.pat_ref("canonical_triad")]
    traits = [onto.trait_ref("rls_enforced")]
    relates = [
        onto.Relation { verb = "belongs_to", target = onto.datum_ref("tenant"), cardinality = "1" }
        onto.Relation { verb = "governed_by", target = onto.datum_ref("work_class"), cardinality = "1" }
    ]
    overrides = { has_disk_format = { table = "workstream_flows", pk = "(tenant_id, id)" } }
}

onto.Datum("goal") {
    title = "Goal"
    statement = "Tenant-scoped autonomous operator goal tracked over time by one or more Workstreams."
    avoid = ["objective_blob", "run_intent"]
    owner = ref.component("api_domain")
    state = ref.component("api_store_tenant").state("tenant_ledger")
    roles = [onto.arch_ref("domain_datum")]
    patterns = [onto.pat_ref("canonical_triad")]
    traits = [onto.trait_ref("rls_enforced")]
    relates = [
        onto.Relation { verb = "belongs_to", target = onto.datum_ref("tenant"), cardinality = "1" }
    ]
    overrides = { has_disk_format = { table = "ao_goals", pk = "(tenant_id, id)" } }
}

onto.Datum("workstream") {
    title = "Workstream"
    statement = "Temporal tracker for any piece of work (an Epic, a Story, a Goal, or a one-off prompt) as it progresses through a WorkstreamFlow; nestable (an Epic workstream parents child Story workstreams) and able to span multiple Sessions (autonomous or human-steered), Deliveries, Attention Items, and HITL gates."
    avoid = ["single_session_job", "flat_run_row", "workflow_bag"]
    owner = ref.component("api_domain")
    state = ref.component("api_store_tenant").state("tenant_ledger")
    roles = [onto.arch_ref("domain_datum")]
    patterns = [onto.pat_ref("canonical_triad")]
    traits = [onto.trait_ref("rls_enforced")]
    relates = [
        onto.Relation { verb = "belongs_to", target = onto.datum_ref("tenant"), cardinality = "1" }
        onto.Relation { verb = "follows_flow", target = onto.datum_ref("workstream_flow"), cardinality = "1" }
        onto.Relation { verb = "parent_of", target = onto.datum_ref("workstream"), cardinality = "0..*" }
        onto.Relation { verb = "tracks_epic", target = onto.datum_ref("epic"), cardinality = "0..1" }
        onto.Relation { verb = "tracks_story", target = onto.datum_ref("story"), cardinality = "0..1" }
        onto.Relation { verb = "tracks_goal", target = onto.datum_ref("goal"), cardinality = "0..1" }
        onto.Relation { verb = "has_many", target = onto.datum_ref("session"), cardinality = "0..*" }
        onto.Relation { verb = "has_many", target = onto.datum_ref("delivery"), cardinality = "0..*" }
        onto.Relation { verb = "surfaces", target = onto.datum_ref("attention_item"), cardinality = "0..*" }
        onto.Relation { verb = "waits_on", target = onto.datum_ref("hitl_approval"), cardinality = "0..*" }
        onto.Relation { verb = "records", target = onto.datum_ref("gate_audit"), cardinality = "0..*" }
    ]
    overrides = { has_disk_format = { table = "workstreams", pk = "(tenant_id, id)" } }
}

onto.Datum("delivery") {
    title = "Delivery"
    statement = "Concrete PR, commit, or artifact output produced by a Workstream within a tenant."
    avoid = ["pr_cache", "artifact_row"]
    owner = ref.component("api_domain")
    state = ref.component("api_store_tenant").state("tenant_ledger")
    roles = [onto.arch_ref("domain_datum")]
    patterns = [onto.pat_ref("canonical_triad")]
    traits = [onto.trait_ref("rls_enforced")]
    relates = [
        onto.Relation { verb = "belongs_to", target = onto.datum_ref("tenant"), cardinality = "1" }
        onto.Relation { verb = "belongs_to", target = onto.datum_ref("workstream"), cardinality = "1" }
    ]
    overrides = { has_disk_format = { table = "deliveries", pk = "(tenant_id, id)" } }
}

onto.Datum("attention_item") {
    title = "Attention Item"
    statement = "Operator inbox item surfacing escalations, approvals, and blocked workstreams within a tenant."
    avoid = ["alert_row", "inbox_blob"]
    owner = ref.component("api_domain")
    state = ref.component("api_store_tenant").state("tenant_ledger")
    roles = [onto.arch_ref("domain_datum")]
    patterns = [onto.pat_ref("canonical_triad")]
    traits = [onto.trait_ref("rls_enforced")]
    relates = [
        onto.Relation { verb = "belongs_to", target = onto.datum_ref("tenant"), cardinality = "1" }
        onto.Relation { verb = "references", target = onto.datum_ref("workstream"), cardinality = "0..1" }
    ]
    overrides = { has_disk_format = { table = "attention_items", pk = "(tenant_id, id)" } }
}

# --- ForgeRepo (`001_execution_state.sql`) ---

onto.Datum("forge_sync_state") {
    title = "Forge Sync State"
    statement = "Per-tenant Git forge synchronization cursor and repository sync metadata."
    avoid = ["repo_cursor", "github_state_blob"]
    owner = ref.component("api_domain")
    state = ref.component("api_store_tenant").state("tenant_ledger")
    roles = [onto.arch_ref("domain_datum")]
    patterns = [onto.pat_ref("canonical_triad")]
    traits = [onto.trait_ref("rls_enforced")]
    relates = [
        onto.Relation { verb = "belongs_to", target = onto.datum_ref("tenant"), cardinality = "1" }
        onto.Relation { verb = "belongs_to", target = onto.datum_ref("repository"), cardinality = "1" }
    ]
    overrides = { has_disk_format = { table = "forge_sync_state", pk = "(tenant_id, repo_key)" } }
}

onto.Datum("forge_webhook_event") {
    title = "Forge Webhook Event"
    statement = "Idempotent append-only log of inbound Git forge webhook deliveries mapped to the owning tenant and repository."
    avoid = ["raw_webhook", "hook_dump"]
    owner = ref.component("api_domain")
    state = ref.component("api_store_tenant").state("tenant_ledger")
    roles = [onto.arch_ref("domain_datum")]
    traits = [onto.trait_ref("rls_enforced"), onto.trait_ref("append_only"), onto.trait_ref("has_data_class"), onto.trait_ref("has_disk_format")]
    relates = [
        onto.Relation { verb = "belongs_to", target = onto.datum_ref("tenant"), cardinality = "1" }
        onto.Relation { verb = "belongs_to", target = onto.datum_ref("repository"), cardinality = "0..1" }
    ]
    overrides = { has_disk_format = { table = "forge_webhook_events", pk = "(tenant_id, delivery_id)" } }
}

# --- SessionRepo (`002_interactive_sessions.sql` -> unified `sessions`) ---

onto.Datum("session") {
    title = "Session"
    statement = "Unified tenant-scoped sandbox/ACP execution session (autonomous agent-driven, human-interactive, or mixed handoff), optionally attached to a Workstream; a Workstream may span multiple Sessions over time."
    avoid = ["interactive_session", "terminal_row", "chat_session_blob"]
    owner = ref.component("api_domain")
    state = ref.component("api_store_tenant").state("tenant_ledger")
    roles = [onto.arch_ref("domain_datum")]
    patterns = [onto.pat_ref("canonical_triad")]
    traits = [onto.trait_ref("rls_enforced")]
    relates = [
        onto.Relation { verb = "belongs_to", target = onto.datum_ref("tenant"), cardinality = "1" }
        onto.Relation { verb = "belongs_to", target = onto.datum_ref("workstream"), cardinality = "0..1" }
        onto.Relation { verb = "has_many", target = onto.datum_ref("session_grant"), cardinality = "0..*" }
        onto.Relation { verb = "has_many", target = onto.datum_ref("session_event"), cardinality = "0..*" }
    ]
    overrides = { has_disk_format = { table = "sessions (legacy: interactive_sessions)", pk = "(tenant_id, id)" } }
}

onto.Datum("session_grant") {
    title = "Session Capability Grant"
    statement = "Scoped files:// WebDAV or workspace capability grant issued to a Session within a tenant."
    avoid = ["session_perm_row", "access_blob"]
    owner = ref.component("api_domain")
    state = ref.component("api_store_tenant").state("tenant_ledger")
    roles = [onto.arch_ref("domain_datum")]
    patterns = [onto.pat_ref("canonical_triad")]
    traits = [onto.trait_ref("rls_enforced")]
    relates = [
        onto.Relation { verb = "belongs_to", target = onto.datum_ref("session"), cardinality = "1" }
    ]
    overrides = { has_disk_format = { table = "session_grants (legacy: interactive_session_grants)", pk = "(tenant_id, id)" } }
}

onto.Datum("session_event") {
    title = "Session Event"
    statement = "Ordered, append-only lifecycle or turn event for a Session keyed by `(tenant_id, session_id, seq)`."
    avoid = ["session_log_blob", "raw_turn"]
    owner = ref.component("api_domain")
    state = ref.component("api_store_tenant").state("tenant_ledger")
    roles = [onto.arch_ref("domain_datum")]
    patterns = [onto.pat_ref("canonical_triad")]
    traits = [onto.trait_ref("rls_enforced"), onto.trait_ref("append_only")]
    relates = [
        onto.Relation { verb = "belongs_to", target = onto.datum_ref("session"), cardinality = "1" }
    ]
    overrides = { has_disk_format = { table = "session_events (legacy: interactive_session_events)", pk = "(tenant_id, session_id, seq)" } }
}

# --- ConnectionRepo (`002_interactive_sessions.sql`) ---

onto.Datum("user_provider_connection") {
    title = "User Provider Connection"
    statement = "Per-tenant, per-principal LLM/coding provider OAuth connection and autonomous opt-in preference."
    avoid = ["provider_secret_row", "oauth_blob"]
    owner = ref.component("api_domain")
    state = ref.component("api_store_tenant").state("tenant_ledger")
    roles = [onto.arch_ref("domain_datum")]
    patterns = [onto.pat_ref("canonical_triad")]
    traits = [onto.trait_ref("rls_enforced")]
    relates = [
        onto.Relation { verb = "belongs_to", target = onto.datum_ref("tenant"), cardinality = "1" }
        onto.Relation { verb = "owned_by", target = onto.datum_ref("principal"), cardinality = "1" }
    ]
    overrides = { has_disk_format = { table = "user_provider_connections", pk = "(tenant_id, principal, provider)" } }
}

# --- MeteringRepo (DB-Backed LLM Metering, Billing & Quotas, RLS) ---

onto.Datum("usage_record") {
    title = "LLM Usage Record"
    statement = "Append-only tenant-scoped database record of metered LLM tokens, USD cost, billing mode, model, and provider emitted by cp_egress and acp_gateway."
    avoid = ["raw_metric_line", "unattributed_tokens"]
    owner = ref.component("billing")
    state = ref.component("api_store_tenant").state("tenant_ledger")
    roles = [onto.arch_ref("domain_datum")]
    patterns = [onto.pat_ref("canonical_triad")]
    traits = [onto.trait_ref("rls_enforced"), onto.trait_ref("append_only")]
    relates = [
        onto.Relation { verb = "belongs_to", target = onto.datum_ref("tenant"), cardinality = "1" }
        onto.Relation { verb = "attributed_to", target = onto.datum_ref("workstream"), cardinality = "0..1" }
        onto.Relation { verb = "attributed_to", target = onto.datum_ref("execution_attempt"), cardinality = "0..1" }
        onto.Relation { verb = "routed_via", target = onto.datum_ref("provider_route"), cardinality = "1" }
    ]
    overrides = { has_disk_format = { table = "usage_records", pk = "(tenant_id, id)" } }
}

onto.Datum("quota_window") {
    title = "Quota Window & Spend Cap"
    statement = "Persisted tenant-scoped rolling subscription quota calibration, empirical trip observations, and budget override ceilings enforced fail-closed by cp_egress."
    avoid = ["ephemeral_counter", "hardcoded_cap"]
    owner = ref.component("billing")
    state = ref.component("api_store_tenant").state("tenant_ledger")
    roles = [onto.arch_ref("domain_datum")]
    patterns = [onto.pat_ref("canonical_triad")]
    traits = [onto.trait_ref("rls_enforced")]
    relates = [
        onto.Relation { verb = "belongs_to", target = onto.datum_ref("tenant"), cardinality = "1" }
        onto.Relation { verb = "caps", target = onto.datum_ref("work_class"), cardinality = "0..1" }
        onto.Relation { verb = "tracks", target = onto.datum_ref("provider_route"), cardinality = "0..1" }
    ]
    overrides = { has_disk_format = { table = "quota_windows", pk = "(tenant_id, id)" } }
}

# ============================================================================
# 6. Compute Fleet, Worker Inventory & Execution Runtime (Hatchet / Live State)
# ============================================================================

onto.Datum("worker") {
    title = "Worker Node (Inventory)"
    statement = "Live capability-advertising worker-daemon host or gVisor pool registered in Hatchet, declaring orthogonal capabilities (deploy_env, nested, GPU, CPU/RAM/disk), warm baselines, packs, and PSI pressure headroom."
    avoid = ["hardcoded_host", "static_runner"]
    owner = ref.component("worker_runtime")
    roles = [onto.arch_ref("domain_datum")]
    traits = [onto.trait_ref("hatchet_backed")]
    relates = [
        onto.Relation { verb = "configured_by", target = onto.datum_ref("worker_config"), cardinality = "1" }
        onto.Relation { verb = "caches", target = onto.datum_ref("pack_image"), cardinality = "0..*" }
    ]
}

onto.Datum("worker_config") {
    title = "Worker Config"
    statement = "Host-level declarative worker-daemon configuration specifying Hatchet mTLS, reserve/floor/PSI pressure thresholds, cgroup limits, and smolvm/gVisor backend settings."
    avoid = ["env_bag", "ad_hoc_flags"]
    owner = ref.component("worker_protocol")
    roles = [onto.arch_ref("domain_datum")]
    traits = [onto.trait_ref("config_backed")]
}

onto.Datum("execution_attempt") {
    title = "Execution Attempt (Run / Lease)"
    statement = "Concrete scheduled Hatchet workflow run or interactive lease persisted in `execution_attempts` (`007_immutability_and_runtime_wiring.sql`) tracking what Workstream, Story, or Session is executing on which Worker, with attempt number, sandbox runtime, and status."
    avoid = ["untracked_job", "raw_pod"]
    owner = ref.component("worker_deliverables")
    state = ref.component("api_store_tenant").state("tenant_ledger")
    roles = [onto.arch_ref("domain_datum")]
    traits = [onto.trait_ref("hatchet_backed"), onto.trait_ref("rls_enforced")]
    relates = [
        onto.Relation { verb = "executes", target = onto.datum_ref("workstream"), cardinality = "0..1" }
        onto.Relation { verb = "hosts_session", target = onto.datum_ref("session"), cardinality = "0..1" }
        onto.Relation { verb = "scheduled_on", target = onto.datum_ref("worker"), cardinality = "1" }
        onto.Relation { verb = "provisions", target = onto.datum_ref("sandbox"), cardinality = "1" }
        onto.Relation { verb = "authenticated_by", target = onto.datum_ref("control_token"), cardinality = "1" }
    ]
    overrides = { has_disk_format = { table = "execution_attempts", pk = "(tenant_id, id)" } }
}

onto.Datum("sandbox") {
    title = "Sandbox (Machine)"
    statement = "Ephemeral zero-credential smolvm microVM or gVisor k8s-sandbox allocated on a Worker for a single ExecutionAttempt, booted from a PackImage."
    avoid = ["shared_container", "privileged_vm"]
    owner = ref.component("worker_sandbox")
    roles = [onto.arch_ref("domain_datum")]
    traits = [onto.trait_ref("ephemeral_runtime"), onto.trait_ref("tenant_scoped")]
    relates = [
        onto.Relation { verb = "runs_on", target = onto.datum_ref("worker"), cardinality = "1" }
        onto.Relation { verb = "booted_from", target = onto.datum_ref("pack_image"), cardinality = "1" }
        onto.Relation { verb = "mounts", target = onto.datum_ref("workspace_binding"), cardinality = "1..*" }
    ]
}

onto.Datum("pack_image") {
    title = "Pack Image (Rootfs)"
    statement = "Reproducible microVM rootfs image and language pack layer constructed by smol-builder and cached across capable Workers."
    avoid = ["mutable_ami", "pet_image"]
    owner = ref.component("smol_builder")
    roles = [onto.arch_ref("domain_datum")]
    traits = [onto.trait_ref("object_store_backed")]
}

# ============================================================================
# 7. Workspaces, Artifacts, Transcripts, Policy, Vault & Planning (Non-DB)
# ============================================================================

onto.Datum("workspace_binding") {
    title = "Workspace Binding"
    statement = "Materialized working tree (`git://`, `files://`, or `scratch://`) mounted inside a Sandbox after fail-closed validation against SessionProfile and WorkClass."
    avoid = ["raw_host_mount", "unchecked_path"]
    owner = ref.component("worker_sandbox")
    roles = [onto.arch_ref("domain_datum")]
    traits = [onto.trait_ref("ephemeral_runtime"), onto.trait_ref("tenant_scoped")]
    relates = [
        onto.Relation { verb = "validated_by", target = onto.datum_ref("session_profile"), cardinality = "0..1" }
        onto.Relation { verb = "seeded_from", target = onto.datum_ref("seed_bundle"), cardinality = "0..1" }
        onto.Relation { verb = "restored_from", target = onto.datum_ref("checkpoint"), cardinality = "0..1" }
    ]
}

onto.Datum("seed_bundle") {
    title = "Git Seed Bundle"
    statement = "Tenant-isolated Git seed bundle archive stored in bundle_store (S3/MinIO or local FS) so workers hydrate repositories without direct forge credentials."
    avoid = ["raw_git_tarball"]
    owner = ref.component("bundle_store")
    roles = [onto.arch_ref("domain_datum")]
    traits = [onto.trait_ref("object_store_backed"), onto.trait_ref("tenant_scoped")]
    relates = [
        onto.Relation { verb = "belongs_to", target = onto.datum_ref("tenant"), cardinality = "1" }
        onto.Relation { verb = "snapshots", target = onto.datum_ref("repository"), cardinality = "1" }
    ]
}

onto.Datum("checkpoint") {
    title = "Workspace Checkpoint"
    statement = "Tenant-isolated interactive workspace snapshot persisted in bundle_store for cross-worker session hibernation and resume."
    avoid = ["unscoped_snapshot"]
    owner = ref.component("bundle_store")
    roles = [onto.arch_ref("domain_datum")]
    traits = [onto.trait_ref("object_store_backed"), onto.trait_ref("tenant_scoped")]
    relates = [
        onto.Relation { verb = "belongs_to", target = onto.datum_ref("tenant"), cardinality = "1" }
        onto.Relation { verb = "snapshots", target = onto.datum_ref("session"), cardinality = "1" }
    ]
}

onto.Datum("transcript") {
    title = "Canonical ACP Transcript"
    statement = "Portable append-only ACP event journal written by acp-broker inside the sandbox for live multi-viewer streaming and cross-worker session handoff."
    avoid = ["stdout_dump", "ephemeral_chat_log"]
    owner = ref.component("acp_broker")
    state = ref.component("acp_broker").state("transcript_journal")
    roles = [onto.arch_ref("domain_datum")]
    traits = [onto.trait_ref("journal_backed"), onto.trait_ref("tenant_scoped"), onto.trait_ref("has_wire_format")]
    relates = [
        onto.Relation { verb = "records", target = onto.datum_ref("session"), cardinality = "0..1" }
        onto.Relation { verb = "records", target = onto.datum_ref("execution_attempt"), cardinality = "0..1" }
    ]
}

onto.Datum("session_turn_span") {
    title = "Session Turn Span (OTel)"
    statement = "OTLP trace span emitted by acp-broker to OpenObserve for every session turn and child tool call, recording turn Origin (`driver` | `human` | `steer`), token Usage, SteerCount, and interrupt/error status."
    avoid = ["unattributed_turn", "plain_log_line"]
    owner = ref.component("acp_broker")
    roles = [onto.arch_ref("domain_datum")]
    traits = [onto.trait_ref("telemetry_backed"), onto.trait_ref("tenant_scoped")]
    relates = [
        onto.Relation { verb = "traces", target = onto.datum_ref("session"), cardinality = "1" }
        onto.Relation { verb = "traces", target = onto.datum_ref("execution_attempt"), cardinality = "0..1" }
    ]
}

onto.Datum("session_profile") {
    title = "Session Profile & Files Policy"
    statement = "Fail-closed files-policy.json x WorkClass x IdP group profile governing allowed workspace bindings, WebDAV space ACLs, and HMAC capability grants."
    avoid = ["ad_hoc_acl"]
    owner = ref.component("files_policy")
    roles = [onto.arch_ref("domain_datum")]
    traits = [onto.trait_ref("config_backed"), onto.trait_ref("tenant_scoped")]
    relates = [
        onto.Relation { verb = "constrained_by", target = onto.datum_ref("work_class"), cardinality = "1" }
    ]
}

onto.Datum("provider_route") {
    title = "LLM / ACP Provider Route"
    statement = "Tenant-scoped LLM/ACP provider route entry persisted in `provider_routes` (`007_immutability_and_runtime_wiring.sql`) that must govern live `cp_egress` and `acp_gateway` routing per `tenant_scoped_provider_routing_and_credentials` and `write_to_effect_control_plane_wiring` (alias, provider, model, billing mode, priority, fallback alias)."
    avoid = ["hardcoded_api_url"]
    owner = ref.component("acp_gateway")
    state = ref.component("api_store_tenant").state("tenant_ledger")
    roles = [onto.arch_ref("domain_datum")]
    traits = [onto.trait_ref("config_backed"), onto.trait_ref("rls_enforced")]
    relates = [
        onto.Relation { verb = "belongs_to", target = onto.datum_ref("tenant"), cardinality = "1" }
    ]
    overrides = { has_disk_format = { table = "provider_routes", pk = "(tenant_id, id)" } }
}

onto.Datum("forge_credential_grant") {
    title = "Forge Credential Grant"
    statement = "Short-lived, repository-scoped GitHub App installation token hydrated on demand by cp_egress through unmodified nono strictly outside sandboxes."
    avoid = ["static_pat", "in_sandbox_secret"]
    owner = ref.component("attempt_tokens")
    roles = [onto.arch_ref("domain_datum")]
    traits = [onto.trait_ref("ephemeral_runtime"), onto.trait_ref("tenant_scoped")]
    relates = [
        onto.Relation { verb = "hydrated_for", target = onto.datum_ref("control_token"), cardinality = "1" }
        onto.Relation { verb = "scoped_to", target = onto.datum_ref("repository"), cardinality = "1" }
    ]
}

onto.Datum("plan_spec") {
    title = "OpenSpec Plan & Breakdown"
    statement = "Git-versioned OpenSpec proposal, delta requirements, scenarios, and story breakdown synced into Epics and Stories by PlanSyncer."
    avoid = ["unversioned_doc"]
    owner = ref.component("openspec")
    state = ref.component("openspec").state("plan_spec")
    roles = [onto.arch_ref("domain_datum")]
    traits = [onto.trait_ref("git_backed"), onto.trait_ref("tenant_scoped")]
    relates = [
        onto.Relation { verb = "stored_in", target = onto.datum_ref("repository"), cardinality = "1" }
        onto.Relation { verb = "syncs_into", target = onto.datum_ref("epic"), cardinality = "0..*" }
    ]
}

onto.Datum("knowledge_corpus") {
    title = "Org Knowledge Corpus"
    statement = "Optional tenant-partitioned FTS + pgvector knowledge retrieval index served over org_context_mcp."
    avoid = ["shared_vector_index"]
    owner = ref.component("org_context")
    roles = [onto.arch_ref("domain_datum")]
    traits = [onto.trait_ref("vector_store_backed"), onto.trait_ref("tenant_scoped")]
    relates = [
        onto.Relation { verb = "belongs_to", target = onto.datum_ref("tenant"), cardinality = "1" }
        onto.Relation { verb = "indexes", target = onto.datum_ref("project"), cardinality = "0..*" }
    ]
}
