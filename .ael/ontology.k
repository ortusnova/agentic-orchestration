"""Layer 1 Architectural Ontology for Agentic Orchestration (ao).

Composes reusable Path 1 pattern packs (`modular_monolith`, `layered_core`, `data_triad`,
`di_boundaries`, `pipes_and_filters`) with AO-specific archetypes, quantified rules,
Unit-of-Work multi-tenant repository units, signals, and bound pipelines — layered
additively atop core AEL 0.3.0 entities with zero duplication.
"""
import ael
import ael.ref
import ael.impl
import onto
import arch_packs.structure.modular_monolith as mm
import arch_packs.structure.layered_core as lc
import arch_packs.data.data_triad as triad
import arch_packs.wiring.di_boundaries as di
import arch_packs.flow.pipes_and_filters as pnf

# ============================================================================
# 1. AO-Specific Architectural Archetypes
# ============================================================================

onto.Archetype("pure_leaf_library") {
    pack = "ao.architecture"
    term_kind = "container"
    applies_to_ael = ["component"]
    title = "Pure Leaf Go Library / Domain Core"
    statement = "Zero-infrastructure Go package owning canonical domain types, schemas, or policies with zero SQL, HTTP, Hatchet, or gateway coupling."
    avoid = ["shared_utils", "common_helpers"]
}

onto.Archetype("tenant_repository_store") {
    pack = "ao.multi_tenant"
    term_kind = "behavior"
    extends = onto.arch_ref("data_mapper")
    applies_to_ael = ["component"]
    title = "Tenant-Scoped Repository Store"
    statement = "Per-entity Data Mapper repositories executing strictly inside Store.Read / Store.WithTx with unexported TenantID, composite (tenant_id, id) keys, and Postgres FORCE ROW LEVEL SECURITY."
    default_traits = [onto.trait_ref("tenant_scoped"), onto.trait_ref("injectable")]
    avoid = ["unscoped_repo", "active_record_model"]
}

onto.Archetype("system_registry_store") {
    pack = "ao.multi_tenant"
    term_kind = "behavior"
    extends = onto.arch_ref("data_mapper")
    applies_to_ael = ["component"]
    title = "System Registry & Root Store"
    statement = "Global system store owning Store lifecycle (Open, Migrate, System, Read, WithTx) and SystemRepos (tenants, tenant_memberships, control_tokens)."
    default_traits = [onto.trait_ref("system_scoped"), onto.trait_ref("injectable")]
    avoid = ["global_db_singleton", "tenant_bypass_store"]
}

onto.Archetype("uow_transaction_boundary") {
    pack = "ao.multi_tenant"
    term_kind = "contract"
    extends = onto.arch_ref("unit_of_work")
    title = "Tenant-Scoped Unit-of-Work Boundary"
    statement = "Single transaction coordinator (`Store.Read`, `Store.WithTx`, `Store.System`) owning `BeginTx`/`Commit`/`Rollback` and Postgres `set_config('app.tenant_id', $1, true)`."
    default_traits = [onto.trait_ref("injectable")]
    avoid = ["inline_tx_helper", "ambient_tx"]
}

onto.Archetype("control_plane_feature") {
    pack = "ao.architecture"
    term_kind = "container"
    applies_to_ael = ["component"]
    title = "Control-Plane Feature Module"
    statement = "Encapsulated modular-monolith capability inside `ao-control --role=control` communicating with persistence strictly through `api_store_tenant` / `api_store_system`."
}

onto.Archetype("token_authority") {
    pack = "ao.architecture"
    term_kind = "container"
    extends = onto.arch_ref("control_plane_feature")
    applies_to_ael = ["component"]
    title = "Token Minting & Introspection Authority"
    statement = "Privileged control-plane module minting, introspecting, and revoking tenant-bound attempt/control tokens via `api_store_system`."
}

onto.Archetype("edge_gateway") {
    pack = "ao.architecture"
    term_kind = "container"
    applies_to_ael = ["component"]
    title = "Isolated Edge Proxy / Tunnel Gateway"
    statement = "Network-facing egress or ACP tunnel module (`--role=egress|acp`) isolated from control-plane SQL persistence and UI handlers."
}

onto.Archetype("optional_edge_adapter") {
    pack = "ao.architecture"
    term_kind = "container"
    applies_to_ael = ["component"]
    title = "Optional Edge Adapter / Pluggable Service"
    statement = "Optional external-facing adapter (`channel_adapters`, `org_context`) that core control-plane modules never depend on."
}

onto.Archetype("untrusted_sandbox_runtime") {
    pack = "ao.architecture"
    term_kind = "container"
    applies_to_ael = ["component"]
    title = "Untrusted Worker / Sandbox Runtime"
    statement = "Worker host daemon or in-sandbox broker executing untrusted agent workloads with zero PostgreSQL or Nono vault credentials."
}

onto.Archetype("build_tooling_component") {
    pack = "ao.architecture"
    term_kind = "container"
    applies_to_ael = ["component"]
    title = "Build & Deployment Tooling"
    statement = "Offline image builder, deploy kit, or repository automation isolated from runtime binaries."
}

onto.Archetype("sql_database_dep") {
    pack = "ao.multi_tenant"
    term_kind = "container"
    applies_to_ael = ["component"]
    title = "SQL Database Driver / Cluster Dependency"
    statement = "CNPG PostgreSQL (`pgx/v5`) and SQLite (`modernc.org/sqlite`) dependencies restricted strictly to persistence stores and composition root."
}

onto.Archetype("orchestrator_dep") {
    pack = "ao.architecture"
    term_kind = "container"
    applies_to_ael = ["component"]
    title = "Durable Workflow Orchestrator Dependency"
    statement = "External Hatchet gRPC orchestrator mediating asynchronous durable workflows between control plane and workers."
}

onto.Archetype("credential_vault_dep") {
    pack = "ao.architecture"
    term_kind = "container"
    applies_to_ael = ["component"]
    title = "Final-Hop Credential Vault Dependency"
    statement = "Unmodified upstream Nono credential-injecting proxy reachable strictly through `cp_egress`."
}

onto.Archetype("external_infra_dep") {
    pack = "ao.architecture"
    term_kind = "container"
    applies_to_ael = ["component"]
    title = "External Infrastructure Boundary"
    statement = "External identity provider, mTLS proxy, telemetry sink, Git forge, or chat network."
}

# ============================================================================
# 2. Attach Archetypes & Patterns to Core AEL Entities (`onto.Play`)
# ============================================================================

# --- External Infrastructure ---

onto.Play(ref.component("cnpg"))            { roles = [onto.arch_ref("sql_database_dep")] }
onto.Play(ref.component("hatchet"))         { roles = [onto.arch_ref("orchestrator_dep")] }
onto.Play(ref.component("nono"))            { roles = [onto.arch_ref("credential_vault_dep")] }
onto.Play(ref.component("idp"))             { roles = [onto.arch_ref("external_infra_dep")] }
onto.Play(ref.component("pomerium"))        { roles = [onto.arch_ref("external_infra_dep")] }
onto.Play(ref.component("openobserve"))     { roles = [onto.arch_ref("external_infra_dep")] }
onto.Play(ref.component("forge_and_specs")) { roles = [onto.arch_ref("external_infra_dep")] }
onto.Play(ref.component("external_chat"))   { roles = [onto.arch_ref("external_infra_dep")] }

# --- Top-Level Deployables & Shared Libraries ---

onto.Play(ref.component("ao_control")) {
    roles = [onto.arch_ref("business_module"), onto.arch_ref("invisible_core")]
    patterns = [
        onto.pat_ref("modular_monolith"),
        onto.pat_ref("di_boundaries"),
        onto.pat_ref("multi_tenant_uow"),
    ]
}

onto.Play(ref.component("workclass_policy")) { roles = [onto.arch_ref("pure_leaf_library"), onto.arch_ref("data_class")] }
onto.Play(ref.component("openspec"))         { roles = [onto.arch_ref("pure_leaf_library"), onto.arch_ref("pipe_source")] }
onto.Play(ref.component("worker_daemon"))    { roles = [onto.arch_ref("untrusted_sandbox_runtime"), onto.arch_ref("pipe_sink")] }
onto.Play(ref.component("acp_broker"))       { roles = [onto.arch_ref("untrusted_sandbox_runtime"), onto.arch_ref("pipe_source")] }
onto.Play(ref.component("smol_builder"))     { roles = [onto.arch_ref("build_tooling_component")] }
onto.Play(ref.component("repo_tooling"))     { roles = [onto.arch_ref("build_tooling_component")] }
onto.Play(ref.component("org_context"))      { roles = [onto.arch_ref("optional_edge_adapter")] }

# --- Control-Plane Internal Modules ---

onto.Play(ref.component("api_domain")) {
    roles = [onto.arch_ref("pure_leaf_library"), onto.arch_ref("data_class")]
}

onto.Play(ref.component("billing")) {
    roles = [onto.arch_ref("pure_leaf_library"), onto.arch_ref("data_class")]
}

onto.Play(ref.component("cp_ports")) {
    roles = [onto.arch_ref("pure_leaf_library")]
}

onto.Play(ref.component("cp_forge")) {
    roles = [onto.arch_ref("control_plane_feature")]
}

onto.Play(ref.component("cp_orchestrator")) {
    roles = [onto.arch_ref("control_plane_feature")]
}

onto.Play(ref.component("api_store_tenant")) {
    roles = [onto.arch_ref("tenant_repository_store"), onto.arch_ref("disk_format")]
    traits = [onto.trait_ref("tenant_scoped"), onto.trait_ref("injectable")]
    relates = [
        onto.Relation { verb = "owns_state", target = ref.component("api_store_tenant").state("tenant_ledger"), cardinality = "1" }
        onto.Relation { verb = "maps_domain", target = ref.component("api_domain") }
    ]
}

onto.Play(ref.component("api_store_system")) {
    roles = [onto.arch_ref("system_registry_store"), onto.arch_ref("uow_transaction_boundary"), onto.arch_ref("disk_format")]
    traits = [onto.trait_ref("system_scoped"), onto.trait_ref("injectable")]
    relates = [
        onto.Relation { verb = "owns_state", target = ref.component("api_store_system").state("system_registry"), cardinality = "1" }
        onto.Relation { verb = "scopes_uow_for", target = ref.component("api_store_tenant"), via = "DBTX + app.tenant_id" }
    ]
}

onto.Play(ref.component("api_service")) {
    roles = [onto.arch_ref("control_plane_feature"), onto.arch_ref("core_service")]
    traits = [onto.trait_ref("injectable")]
    relates = [
        onto.Relation { verb = "opens_uow_via", target = ref.component("api_store_system"), via = "Store.System / Store.Read / Store.WithTx" }
        onto.Relation { verb = "uses_repos", target = ref.component("api_store_tenant"), via = "Repos" }
    ]
}

onto.Play(ref.component("ao_admin")) {
    roles = [onto.arch_ref("control_plane_feature")]
    relates = [
        onto.Relation { verb = "calls_service", target = ref.component("api_service"), via = "TenantService" }
        onto.Relation { verb = "opens_store", target = ref.component("api_store_system"), via = "store.Open" }
    ]
}

onto.Play(ref.component("api_http")) {
    roles = [onto.arch_ref("control_plane_feature"), onto.arch_ref("wire_format")]
    relates = [
        onto.Relation { verb = "opens_uow_via", target = ref.component("api_store_system"), via = "Store.Read / Store.WithTx" }
        onto.Relation { verb = "uses_repos", target = ref.component("api_store_tenant"), via = "Repos" }
    ]
}

onto.Play(ref.component("attempt_tokens"))      { roles = [onto.arch_ref("token_authority")] }
onto.Play(ref.component("bundle_store"))        { roles = [onto.arch_ref("control_plane_feature")] }
onto.Play(ref.component("ci_rehearsal"))        { roles = [onto.arch_ref("control_plane_feature")] }
onto.Play(ref.component("files_policy"))        { roles = [onto.arch_ref("control_plane_feature")] }
onto.Play(ref.component("story_dispatcher"))    { roles = [onto.arch_ref("control_plane_feature"), onto.arch_ref("core_service")] }
onto.Play(ref.component("workstream_dispatch")) { roles = [onto.arch_ref("control_plane_feature"), onto.arch_ref("pipe_source")] }
onto.Play(ref.component("romcp"))               { roles = [onto.arch_ref("control_plane_feature")] }

onto.Play(ref.component("cp_egress"))           { roles = [onto.arch_ref("edge_gateway"), onto.arch_ref("pipe_filter")] }
onto.Play(ref.component("acp_gateway"))         { roles = [onto.arch_ref("edge_gateway"), onto.arch_ref("pipe_filter")] }
onto.Play(ref.component("channel_adapters"))    { roles = [onto.arch_ref("optional_edge_adapter")] }

onto.Play(ref.component("web_ui"))              { roles = [onto.arch_ref("thin_frontend")] }
onto.Play(ref.component("ao_cli"))              { roles = [onto.arch_ref("thin_frontend")] }
onto.Play(ref.component("ao_control_cli"))      { roles = [onto.arch_ref("composition_root")] }

# --- Worker-Daemon Internal Modules ---

onto.Play(ref.component("worker_protocol"))     { roles = [onto.arch_ref("pure_leaf_library"), onto.arch_ref("data_class")] }
onto.Play(ref.component("worker_sandbox"))      { roles = [onto.arch_ref("untrusted_sandbox_runtime")] }
onto.Play(ref.component("worker_deliverables")) { roles = [onto.arch_ref("untrusted_sandbox_runtime")] }
onto.Play(ref.component("worker_runtime"))      { roles = [onto.arch_ref("untrusted_sandbox_runtime"), onto.arch_ref("composition_root")] }

# --- Core States ---

onto.Play(ref.component("api_store_tenant").state("tenant_ledger")) {
    roles = [onto.arch_ref("disk_format")]
    traits = [onto.trait_ref("rls_enforced")]
}

onto.Play(ref.component("api_store_system").state("system_registry")) {
    roles = [onto.arch_ref("disk_format")]
    traits = [onto.trait_ref("system_scoped")]
}

# ============================================================================
# 3. Quantified Architectural & Multi-Tenant Rules (`onto.Rule`)
# ============================================================================

onto.Rule("ao_pure_leaves_zero_infra") {
    pack = "ao.architecture"
    per = [ref.decision("pure_go_core_libraries"), ref.decision("multi_tenant_uow_store")]
    title = "Pure Leaf Libraries & Domain Core Forbid Persistence, Orchestrator, Gateways & Workers"
    statement = "Domain core (`api_domain`), `billing`, `workclass_policy`, `openspec`, and `worker_protocol` remain zero-infra pure Go modules."
    for_each = onto.Selector { archetypes = [onto.arch_ref("pure_leaf_library")] }
    forbids = [
        onto.EdgeConstraint {
            predicate = "imports"
            target = onto.Selector {
                archetypes = [
                    onto.arch_ref("sql_database_dep"),
                    onto.arch_ref("tenant_repository_store"),
                    onto.arch_ref("system_registry_store"),
                    onto.arch_ref("orchestrator_dep"),
                    onto.arch_ref("credential_vault_dep"),
                    onto.arch_ref("edge_gateway"),
                    onto.arch_ref("optional_edge_adapter"),
                ]
            }
            per = [ref.decision("pure_go_core_libraries"), ref.decision("multi_tenant_uow_store")]
            reason = "Pure domain models and policy/spec leaves must stay free of SQL drivers, repositories, Hatchet, egress proxies, and optional adapters."
        }
    ]
}

onto.Rule("ao_only_persistence_imports_sql") {
    pack = "ao.multi_tenant"
    per = [ref.invariant("tenant_data_isolation"), ref.decision("multi_tenant_uow_store")]
    title = "Only Persistence Stores & Composition Root May Import SQL Drivers"
    statement = "Control-plane feature modules, edge gateways, thin frontends, and untrusted workers never import PostgreSQL or SQLite drivers directly."
    for_each = onto.Selector {
        archetypes = [
            onto.arch_ref("control_plane_feature"),
            onto.arch_ref("edge_gateway"),
            onto.arch_ref("thin_frontend"),
            onto.arch_ref("untrusted_sandbox_runtime"),
        ]
    }
    forbids = [
        onto.EdgeConstraint {
            predicate = "imports"
            target = onto.Selector { archetypes = [onto.arch_ref("sql_database_dep")] }
            per = [ref.invariant("tenant_data_isolation")]
            reason = "All SQL access must route through Store.System / Store.Read / Store.WithTx so tenant_id scoping and Postgres RLS cannot be bypassed."
        }
    ]
}

onto.Rule("ao_uow_owns_transactions_exclusively") {
    pack = "ao.multi_tenant"
    per = [ref.decision("multi_tenant_uow_store"), ref.invariant("tenant_data_isolation")]
    title = "Per-Entity Repositories Never Manage Transactions Directly"
    statement = "Only the root Unit-of-Work boundary (`uow_transaction_boundary`) may call `BeginTx`, `Commit`, or `Rollback`; per-entity repositories execute solely on their injected `DBTX`."
    for_each = onto.Selector { archetypes = [onto.arch_ref("tenant_repository_store")] }
    forbids = [
        onto.EdgeConstraint {
            predicate = "calls"
            target = onto.Selector { archetypes = [onto.arch_ref("sql_database_dep")] }
            patterns = ["BeginTx", "Begin", "Commit", "Rollback"]
            per = [ref.decision("multi_tenant_uow_store")]
            reason = "Scattering BeginTx inside repository methods breaks cross-repository atomic Unit-of-Work transactions and Postgres SET LOCAL app.tenant_id binding."
        }
    ]
}

onto.Rule("ao_tenant_mutations_route_through_uow") {
    pack = "ao.multi_tenant"
    per = [ref.invariant("tenant_data_isolation"), ref.invariant("rbac_approvals_authoritative")]
    title = "All Tenant Ledger Access Routes Through Unit-of-Work Store"
    statement = "Control-plane feature modules mutating tenant-scoped data must enter via `uow_transaction_boundary` (`Store.Read` / `Store.WithTx`) with a verified `Principal.TenantID`."
    for_each = onto.Selector { archetypes = [onto.arch_ref("control_plane_feature")] }
    must_route_through = [
        onto.RouteConstraint {
            destination = onto.Selector { traits = [onto.trait_ref("tenant_scoped")] }
            via = [onto.arch_ref("uow_transaction_boundary"), onto.arch_ref("tenant_repository_store")]
            predicate = "calls"
            per = [ref.invariant("tenant_data_isolation")]
            reason = "Prevents un-scoped queries and guarantees PostgreSQL FORCE ROW LEVEL SECURITY `app.tenant_id` is bound before any tenant repo executes."
        }
    ]
}

onto.Rule("ao_system_store_restricted_callers") {
    pack = "ao.multi_tenant"
    per = [ref.invariant("tenant_data_isolation"), ref.decision("multi_tenant_uow_store")]
    title = "Global System Store Restricted to Auth, Token Authority & Composition Root"
    statement = "Only verified auth/admin control-plane handlers, `token_authority`, and `composition_root` may invoke `Store.System` (`SystemRepos`)."
    for_each = onto.Selector { archetypes = [onto.arch_ref("system_registry_store")] }
    exclusive = [
        onto.ExclusiveCapability {
            predicate = "calls"
            only_in = [
                onto.arch_ref("control_plane_feature"),
                onto.arch_ref("token_authority"),
                onto.arch_ref("composition_root"),
            ]
            per = [ref.invariant("tenant_data_isolation")]
            reason = "Keeps global non-RLS tables (`tenants`, `tenant_memberships`, `control_tokens`) isolated to auth resolution and token introspection."
        }
    ]
}

onto.Rule("ao_untrusted_workers_no_db_or_vault") {
    pack = "ao.architecture"
    per = [ref.invariant("egress_fail_closed_through_nono"), ref.invariant("rbac_approvals_authoritative")]
    title = "Untrusted Workers & Sandboxes Never Access Database or Credential Vault"
    statement = "Worker hosts and in-sandbox brokers have zero direct access to PostgreSQL or Nono secrets."
    for_each = onto.Selector { archetypes = [onto.arch_ref("untrusted_sandbox_runtime")] }
    forbids = [
        onto.EdgeConstraint {
            predicate = "imports"
            target = onto.Selector {
                archetypes = [onto.arch_ref("sql_database_dep"), onto.arch_ref("credential_vault_dep")]
            }
            per = [ref.invariant("egress_fail_closed_through_nono")]
            reason = "Untrusted execution workloads must route exclusively through control_api and cp_egress."
        }
    ]
}

onto.Rule("ao_core_never_imports_optional_edges") {
    pack = "ao.architecture"
    per = [ref.decision("optional_edge_uis_and_context")]
    title = "Control-Plane Modules Never Import Optional Chat or Edge Adapters"
    statement = "Core control-plane features, stores, gateways, and composition root remain independent of optional edge adapters (`channel_adapters`)."
    for_each = onto.Selector {
        archetypes = [
            onto.arch_ref("control_plane_feature"),
            onto.arch_ref("tenant_repository_store"),
            onto.arch_ref("system_registry_store"),
            onto.arch_ref("edge_gateway"),
            onto.arch_ref("composition_root"),
        ]
    }
    forbids = [
        onto.EdgeConstraint {
            predicate = "imports"
            target = onto.Selector { archetypes = [onto.arch_ref("optional_edge_adapter")] }
            per = [ref.decision("optional_edge_uis_and_context")]
            reason = "Optional edge adapters depend inward on control_api, never the reverse."
        }
    ]
}

onto.Rule("ao_edge_gateways_isolated_from_control_and_store") {
    pack = "ao.architecture"
    per = [ref.decision("lean_modular_monolith_control_plane")]
    title = "Isolated Edge Gateways (cp_egress & acp_gateway) Never Import Control HTTP, Stores, or Orchestrator"
    statement = "Split-role edge gateways (`cp_egress`, `acp_gateway`) stay isolated from SQL persistence, control HTTP handlers, thin frontends, and the durable orchestrator (Invariant 11)."
    for_each = onto.Selector { archetypes = [onto.arch_ref("edge_gateway")] }
    forbids = [
        onto.EdgeConstraint {
            predicate = "imports"
            target = onto.Selector {
                archetypes = [
                    onto.arch_ref("tenant_repository_store"),
                    onto.arch_ref("system_registry_store"),
                    onto.arch_ref("sql_database_dep"),
                    onto.arch_ref("orchestrator_dep"),
                    onto.arch_ref("wire_format"),
                    onto.arch_ref("thin_frontend"),
                ]
            }
            per = [ref.decision("lean_modular_monolith_control_plane")]
            reason = "Role-isolated egress and ACP gateways must never import control-plane persistence, UI/HTTP handlers, or orchestrator SDKs."
        }
    ]
}

onto.Rule("ao_thin_frontends_wire_only") {
    pack = "ao.architecture"
    per = [ref.decision("lean_modular_monolith_control_plane")]
    title = "Thin Frontends (ao CLI & Embedded Web UI) Never Import Backend Internals"
    statement = "CLI and embedded SPA handlers talk strictly over `control_api` and never import stores, gateways, dispatchers, or orchestrators."
    for_each = onto.Selector { archetypes = [onto.arch_ref("thin_frontend")] }
    forbids = [
        onto.EdgeConstraint {
            predicate = "imports"
            target = onto.Selector {
                archetypes = [
                    onto.arch_ref("tenant_repository_store"),
                    onto.arch_ref("system_registry_store"),
                    onto.arch_ref("edge_gateway"),
                    onto.arch_ref("sql_database_dep"),
                    onto.arch_ref("orchestrator_dep"),
                    onto.arch_ref("optional_edge_adapter"),
                ]
            }
            per = [ref.decision("lean_modular_monolith_control_plane")]
            reason = "Thin operator surfaces remain pure wire/static-asset frontends."
        }
    ]
}

# Composite Pattern bundling Multi-Tenant Isolation + Data Triad + Unit-of-Work Rules
onto.Pattern("multi_tenant_uow") {
    pack = "ao.multi_tenant"
    title = "Multi-Tenant Shared-Schema Unit-of-Work Store"
    statement = "Combines verified TenantID auth resolution, Store.System / Store.Read / Store.WithTx Unit-of-Work transactions, per-entity Data Mapper repos, composite (tenant_id, id) FKs, and PostgreSQL FORCE ROW LEVEL SECURITY."
    composes_traits = [
        onto.trait_ref("tenant_scoped"),
        onto.trait_ref("injectable"),
    ]
    enforces_rules = [
        onto.rule_ref("ao_only_persistence_imports_sql"),
        onto.rule_ref("ao_uow_owns_transactions_exclusively"),
        onto.rule_ref("ao_tenant_mutations_route_through_uow"),
        onto.rule_ref("ao_system_store_restricted_callers"),
        onto.rule_ref("data_triad_append_only_no_update_delete"),
    ]
    enforces_pipelines = [onto.pipe_ref("tenant_scoped_uow_flow")]
}

# ============================================================================
# 4. Single-Responsibility Behavioral Units (`onto.Unit`) & Signals (`onto.Signal`)
# ============================================================================

# --- Root Store UoW & System Repositories (`api_store_system`) ---

onto.Unit("root_store_uow") {
    title = "Root Store & Unit-of-Work Coordinator"
    statement = "Owns `*sql.DB` pool, migrations, `Store.System`, `Store.Read`, and `Store.WithTx` (validating non-empty `domain.TenantID`, setting Postgres `app.tenant_id`, and managing `BeginTx`/`Commit`/`Rollback`)."
    in_component = ref.component("api_store_system")
    roles = [onto.arch_ref("uow_transaction_boundary"), onto.arch_ref("system_registry_store")]
    traits = [onto.trait_ref("injectable")]
    operations = [ref.component("api_store_tenant").operation("with_tx")]
    preserves = [ref.invariant("tenant_data_isolation")]
    relates = [
        onto.Relation { verb = "constructs_on_tx", target = onto.unit_ref("project_repo"), via = "Repos (DBTX + TenantID)" }
        onto.Relation { verb = "constructs_on_tx", target = onto.unit_ref("work_repo"), via = "Repos (DBTX + TenantID)" }
        onto.Relation { verb = "constructs_on_tx", target = onto.unit_ref("approval_repo"), via = "Repos (DBTX + TenantID)" }
        onto.Relation { verb = "constructs_on_tx", target = onto.unit_ref("execution_repo"), via = "Repos (DBTX + TenantID)" }
        onto.Relation { verb = "constructs_on_tx", target = onto.unit_ref("forge_repo"), via = "Repos (DBTX + TenantID)" }
        onto.Relation { verb = "constructs_on_tx", target = onto.unit_ref("session_repo"), via = "Repos (DBTX + TenantID)" }
        onto.Relation { verb = "constructs_on_tx", target = onto.unit_ref("connection_repo"), via = "Repos (DBTX + TenantID)" }
        onto.Relation { verb = "constructs_on_tx", target = onto.unit_ref("metering_repo"), via = "Repos (DBTX + TenantID)" }
        onto.Relation { verb = "constructs_on_system", target = onto.unit_ref("tenant_repo"), via = "SystemRepos" }
        onto.Relation { verb = "constructs_on_system", target = onto.unit_ref("control_token_repo"), via = "SystemRepos" }
    ]
}

onto.Unit("tenant_repo") {
    title = "Tenant & Membership System Repository"
    statement = "Manages global `tenants` and `tenant_memberships` inside `Store.System`."
    in_component = ref.component("api_store_system")
    roles = [onto.arch_ref("system_registry_store")]
    traits = [onto.trait_ref("system_scoped"), onto.trait_ref("injectable")]
    preserves = [ref.invariant("tenant_data_isolation")]
    relates = [
        onto.Relation { verb = "maps", target = onto.datum_ref("tenant") }
        onto.Relation { verb = "maps", target = onto.datum_ref("tenant_membership") }
    ]
}

onto.Unit("control_token_repo") {
    title = "Control Token System Repository"
    statement = "Introspects `control_tokens` globally by `token_hash` and supports tenant-scoped listing/revocation inside `Store.System`."
    in_component = ref.component("api_store_system")
    roles = [onto.arch_ref("system_registry_store")]
    traits = [onto.trait_ref("system_scoped"), onto.trait_ref("injectable")]
    preserves = [ref.invariant("tenant_data_isolation")]
    relates = [
        onto.Relation { verb = "maps", target = onto.datum_ref("control_token") }
    ]
}

# --- Per-Entity Tenant Repositories (`api_store_tenant`, inside `Repos`) ---

onto.Unit("project_repo") {
    title = "Catalog Repository (Projects, Repositories, WorkClasses, ProviderRoutes)"
    statement = "Tenant-scoped Data Mapper repository (`CatalogRepo` in `catalog.go`) over `DBTX` managing `projects`, `repositories`, tenant `workclasses` policies, and `provider_routes`."
    in_component = ref.component("api_store_tenant")
    roles = [onto.arch_ref("tenant_repository_store")]
    traits = [onto.trait_ref("tenant_scoped"), onto.trait_ref("injectable")]
    preserves = [
        ref.invariant("tenant_data_isolation"),
        ref.invariant("workclass_fail_closed"),
    ]
    relates = [
        onto.Relation { verb = "maps", target = onto.datum_ref("project") }
        onto.Relation { verb = "maps", target = onto.datum_ref("repository") }
        onto.Relation { verb = "maps", target = onto.datum_ref("work_class") }
        onto.Relation { verb = "maps", target = onto.datum_ref("provider_route") }
    ]
}

onto.Unit("work_repo") {
    title = "Work Repository (Epics, Stories, Dependencies)"
    statement = "Tenant-scoped Data Mapper repository over `DBTX` managing `epics`, `stories`, and `story_dependencies`."
    in_component = ref.component("api_store_tenant")
    roles = [onto.arch_ref("tenant_repository_store")]
    traits = [onto.trait_ref("tenant_scoped"), onto.trait_ref("injectable")]
    preserves = [ref.invariant("tenant_data_isolation")]
    relates = [
        onto.Relation { verb = "maps", target = onto.datum_ref("epic") }
        onto.Relation { verb = "maps", target = onto.datum_ref("story") }
        onto.Relation { verb = "maps", target = onto.datum_ref("story_dependency") }
    ]
}

onto.Unit("approval_repo") {
    title = "Approval & Audit Repository"
    statement = "Tenant-scoped Data Mapper repository managing durable `hitl_approvals` and append-only `approval_audit` / `ao_gate_audit` rows."
    in_component = ref.component("api_store_tenant")
    roles = [onto.arch_ref("tenant_repository_store")]
    traits = [onto.trait_ref("tenant_scoped"), onto.trait_ref("injectable")]
    operations = [ref.component("api_store_tenant").operation("persist_approval_decision")]
    preserves = [
        ref.invariant("rbac_approvals_authoritative"),
        ref.invariant("tenant_data_isolation"),
    ]
    relates = [
        onto.Relation { verb = "maps", target = onto.datum_ref("approval_record") }
        onto.Relation { verb = "maps", target = onto.datum_ref("hitl_approval") }
        onto.Relation { verb = "maps", target = onto.datum_ref("gate_audit") }
    ]
}

onto.Unit("execution_repo") {
    title = "Execution State Repository"
    statement = "Tenant-scoped Data Mapper repository (`ExecutionRepo` in `execution.go`) over `DBTX` managing `workstream_flows`, `ao_goals`, nested `workstreams`, `deliveries`, `attention_items`, and `execution_attempts`."
    in_component = ref.component("api_store_tenant")
    roles = [onto.arch_ref("tenant_repository_store")]
    traits = [onto.trait_ref("tenant_scoped"), onto.trait_ref("injectable")]
    preserves = [ref.invariant("tenant_data_isolation")]
    relates = [
        onto.Relation { verb = "maps", target = onto.datum_ref("workstream_flow") }
        onto.Relation { verb = "maps", target = onto.datum_ref("goal") }
        onto.Relation { verb = "maps", target = onto.datum_ref("workstream") }
        onto.Relation { verb = "maps", target = onto.datum_ref("delivery") }
        onto.Relation { verb = "maps", target = onto.datum_ref("attention_item") }
        onto.Relation { verb = "maps", target = onto.datum_ref("execution_attempt") }
    ]
}

onto.Unit("forge_repo") {
    title = "Forge Sync & Webhook Repository"
    statement = "Tenant-scoped Data Mapper repository managing `forge_sync_state` and append-only `forge_webhook_events`."
    in_component = ref.component("api_store_tenant")
    roles = [onto.arch_ref("tenant_repository_store")]
    traits = [onto.trait_ref("tenant_scoped"), onto.trait_ref("injectable")]
    preserves = [ref.invariant("tenant_data_isolation")]
    relates = [
        onto.Relation { verb = "maps", target = onto.datum_ref("forge_sync_state") }
        onto.Relation { verb = "maps", target = onto.datum_ref("forge_webhook_event") }
    ]
}

onto.Unit("session_repo") {
    title = "Session Repository"
    statement = "Tenant-scoped Data Mapper repository managing unified `sessions` (autonomous or human-interactive), `session_grants`, and append-only `session_events`."
    in_component = ref.component("api_store_tenant")
    roles = [onto.arch_ref("tenant_repository_store")]
    traits = [onto.trait_ref("tenant_scoped"), onto.trait_ref("injectable")]
    preserves = [ref.invariant("tenant_data_isolation")]
    relates = [
        onto.Relation { verb = "maps", target = onto.datum_ref("session") }
        onto.Relation { verb = "maps", target = onto.datum_ref("session_grant") }
        onto.Relation { verb = "maps", target = onto.datum_ref("session_event") }
    ]
}

onto.Unit("connection_repo") {
    title = "User Provider Connection Repository"
    statement = "Tenant-scoped Data Mapper repository managing per-company, per-principal `user_provider_connections`."
    in_component = ref.component("api_store_tenant")
    roles = [onto.arch_ref("tenant_repository_store")]
    traits = [onto.trait_ref("tenant_scoped"), onto.trait_ref("injectable")]
    preserves = [ref.invariant("tenant_data_isolation")]
    relates = [
        onto.Relation { verb = "maps", target = onto.datum_ref("user_provider_connection") }
    ]
}

onto.Unit("metering_repo") {
    title = "LLM Metering & Quota Repository"
    statement = "Tenant-scoped Data Mapper repository (`MeteringRepo` in `metering.go`) managing append-only `usage_records` and `quota_windows` spend caps."
    in_component = ref.component("api_store_tenant")
    roles = [onto.arch_ref("tenant_repository_store")]
    traits = [onto.trait_ref("tenant_scoped"), onto.trait_ref("injectable")]
    preserves = [
        ref.invariant("tenant_data_isolation"),
        ref.invariant("egress_fail_closed_through_nono"),
    ]
    relates = [
        onto.Relation { verb = "maps", target = onto.datum_ref("usage_record") }
        onto.Relation { verb = "maps", target = onto.datum_ref("quota_window") }
    ]
}

onto.Unit("worker_fabric") {
    title = "Worker Compute Fabric Contracts (JobClient, SandboxRuntime, TieredCache)"
    statement = "Least-privilege compute-fabric interfaces in `worker-daemon/internal/fabric` separating sandbox provisioning and tiered artifact caching from domain Deliverable Adapters (Invariants 2 & 5)."
    in_component = ref.component("worker_protocol")
    roles = [onto.arch_ref("pure_leaf_library")]
    preserves = [ref.invariant("worker_capability_admission")]
}

# --- Auth, Controllers, Services & Composition Root ---

onto.Unit("tenant_auth_middleware") {
    title = "Auth & Verified Tenant Context Middleware"
    statement = "Authenticates human/token callers and resolves non-empty `Principal.TenantID` fail-closed before any tenant-scoped handler executes."
    in_component = ref.component("api_http")
    roles = [onto.arch_ref("frontend_controller")]
    operations = [
        ref.component("api_http").operation("authenticate_request"),
        ref.component("api_http").operation("resolve_tenant_context"),
    ]
    preserves = [
        ref.invariant("rbac_approvals_authoritative"),
        ref.invariant("tenant_data_isolation"),
    ]
    relates = [
        onto.Relation { verb = "resolves_via", target = onto.unit_ref("tenant_repo") }
        onto.Relation { verb = "produces", target = onto.datum_ref("principal") }
    ]
    code = [
        impl.symbol("Authenticator::Authenticate", file = "control-plane/internal/api/http/auth.go"),
        impl.symbol("Authenticator::RequireApprover", file = "control-plane/internal/api/http/auth.go"),
    ]
    verified_by = [impl.symbol("TestAuthentikForwardAuthAndUntrustedPeerSpoofing")]
}

onto.Unit("stories_http_controller") {
    title = "Stories HTTP Approval Controller"
    statement = "Validates RBAC/MFA/CSRF and invokes `Store.WithTx(ctx, principal.TenantID, ...)` to atomically update Story status and append ApprovalRecord."
    in_component = ref.component("api_http")
    roles = [onto.arch_ref("frontend_controller")]
    operations = [ref.component("api_http").operation("handle_story_decision")]
    preserves = [
        ref.invariant("rbac_approvals_authoritative"),
        ref.invariant("tenant_data_isolation"),
    ]
    relates = [
        onto.Relation { verb = "opens_uow", target = onto.unit_ref("root_store_uow") }
        onto.Relation { verb = "calls_in_tx", target = onto.unit_ref("work_repo") }
        onto.Relation { verb = "calls_in_tx", target = onto.unit_ref("approval_repo") }
        onto.Relation { verb = "emits", target = onto.signal_ref("approval_committed") }
    ]
    code = [impl.symbol("StoriesHandler::handleStoryDecision", file = "control-plane/internal/api/http/stories.go")]
    verified_by = [
        impl.symbol("TestStories_CRUDAndRBACApprovalAudit"),
        impl.symbol("TestStories_ApproverMFARequiredAndCSRFEnforced"),
    ]
}

onto.Unit("story_dispatcher_service") {
    title = "RBAC-Approved Story Dispatcher Service"
    statement = "Evaluates WorkClass pre-execute gates fail-closed, mints tenant-bound attempt tokens, and dispatches ready stories to Hatchet."
    in_component = ref.component("story_dispatcher")
    roles = [onto.arch_ref("core_service")]
    traits = [onto.trait_ref("injectable")]
    operations = [
        ref.component("story_dispatcher").operation("dispatch_story"),
        ref.component("story_dispatcher").operation("authorize_pre_execute"),
    ]
    preserves = [
        ref.invariant("workclass_fail_closed"),
        ref.invariant("rbac_approvals_authoritative"),
    ]
    code = [
        impl.symbol("Dispatcher::DispatchStory", file = "control-plane/internal/dispatcher/dispatcher.go"),
        impl.symbol("Dispatcher::authorizePreExecute", file = "control-plane/internal/dispatcher/dispatcher.go"),
    ]
    verified_by = [impl.symbol("TestDispatchStory_ApprovedStoryMintsTokenAndTriggersHatchet")]
}

onto.Unit("egress_gate_proxy") {
    title = "Sandbox Egress Gate Proxy"
    statement = "Authenticates sandbox attempt tokens, enforces host allowlists fail-closed, meters LLM traffic, and forwards authorized calls to unmodified nono."
    in_component = ref.component("cp_egress")
    roles = [onto.arch_ref("edge_gateway"), onto.arch_ref("pipe_filter")]
    operations = [ref.component("cp_egress").operation("enforce_connect_gate")]
    preserves = [ref.invariant("egress_fail_closed_through_nono")]
    code = [impl.symbol("Gate::ServeHTTP", file = "control-plane/internal/egress/egress.go")]
    verified_by = [impl.symbol("TestHostNotAllowed"), impl.symbol("TestModelRequestThroughNono")]
}

onto.Unit("ao_control_bootstrap") {
    title = "ao-control Composition Root"
    statement = "Single wiring entrypoint constructing `*sql.DB`, `Store`, policy evaluators, and HTTP/egress/ACP servers per `--role=all|control|egress|acp`."
    in_component = ref.component("ao_control_cli")
    roles = [onto.arch_ref("composition_root")]
    relates = [
        onto.Relation { verb = "wires", target = onto.unit_ref("root_store_uow") }
        onto.Relation { verb = "wires", target = onto.unit_ref("tenant_auth_middleware") }
        onto.Relation { verb = "wires", target = onto.unit_ref("story_dispatcher_service") }
        onto.Relation { verb = "wires", target = onto.unit_ref("egress_gate_proxy") }
    ]
}

# --- Signals ---

onto.Signal("approval_committed") {
    title = "Approval Decision Committed"
    statement = "Atomic completion of a tenant-scoped Story or HITL gate approval decision with its immutable RBAC audit record."
    owner = ref.component("api_domain")
    roles = [onto.arch_ref("domain_datum")]
    payload = onto.datum_ref("approval_record")
}

# ============================================================================
# 5. Reusable Multi-Tenant UoW Pipeline & Concrete Flow Bindings
# ============================================================================

onto.Pipeline("tenant_scoped_uow_flow") {
    pack = "ao.multi_tenant"
    title = "Tenant-Scoped Unit-of-Work Persistence Pipeline"
    statement = "Enforces verified Principal.TenantID extraction before entering Store.WithTx, binding Postgres transaction-local `app.tenant_id`, and executing multiple per-entity repositories atomically on one DBTX."
    participants = {
        auth = onto.arch_ref("frontend_controller")
        uow = onto.arch_ref("uow_transaction_boundary")
        primary_repo = onto.arch_ref("tenant_repository_store")
        audit_repo = onto.arch_ref("tenant_repository_store")
    }
    stages = [
        onto.Stage {
            id = "resolve_tenant"
            actor = onto.arch_ref("frontend_controller")
            boundary = "pure_in_memory"
            produces = [onto.arch_ref("domain_datum")]
            guarantees = "Non-empty Principal.TenantID derived strictly from verified IdP claims or introspected tokens; empty TenantID fails closed."
        }
        onto.Stage {
            id = "open_rls_tx"
            actor = onto.arch_ref("uow_transaction_boundary")
            boundary = "same_transaction"
            must_co_occur = ["BeginTx", "set_config('app.tenant_id', tenantID, true)"]
            guarantees = "Shared DBTX transaction opened with Postgres FORCE ROW LEVEL SECURITY bound to verified TenantID and unexported TenantID on Repos."
        }
        onto.Stage {
            id = "atomic_repo_writes"
            actor = onto.arch_ref("tenant_repository_store")
            boundary = "same_transaction"
            must_co_occur = ["primary entity mutation", "append-only RBAC audit insert"]
            compensation = "Automatic tx.Rollback() on error or panic leaves zero partial state."
            guarantees = "All participating repositories commit or roll back atomically within the single tenant boundary."
        }
    ]
    forbid_shortcuts = [
        onto.EdgeConstraint {
            predicate = "imports"
            target = onto.Selector { archetypes = [onto.arch_ref("sql_database_dep")] }
            reason = "Handlers must never bypass Store.WithTx to query PostgreSQL or SQLite directly."
        }
    ]
    required_verifiers = [
        "Cross-tenant read/update/delete/FK isolation test under both SQLite and PostgreSQL FORCE ROW LEVEL SECURITY",
        "Empty TenantID fails closed without opening a database transaction",
        "Atomic rollback test proving failed audit write rolls back story update",
    ]
}

onto.BindPipeline(ref.flow("tenant_approval_commit")) {
    follows = onto.pipe_ref("tenant_scoped_uow_flow")
    bindings = {
        auth = onto.unit_ref("tenant_auth_middleware")
        uow = onto.unit_ref("root_store_uow")
        primary_repo = onto.unit_ref("work_repo")
        audit_repo = onto.unit_ref("approval_repo")
    }
    preserves = [
        ref.invariant("rbac_approvals_authoritative"),
        ref.invariant("tenant_data_isolation"),
    ]
    verified_by = [
        impl.symbol("TestStories_CRUDAndRBACApprovalAudit"),
        impl.symbol("TestAOGateDecisionRBACDualAuditAndHITLSettle"),
    ]
}

onto.BindPipeline(ref.flow("request_to_worker_execution")) {
    follows = onto.pipe_ref("pipes_and_filters_chain")
    bindings = {
        source = ref.component("workstream_dispatch")
        stage_filter = ref.component("workclass_policy")
        pipe = onto.datum_ref("workstream")
        sink = ref.component("worker_daemon")
    }
    preserves = [
        ref.invariant("workclass_fail_closed"),
        ref.invariant("worker_capability_admission"),
    ]
    verified_by = [
        impl.symbol("TestSpawnWorkstream_AuthAndUnauthorizedCallersFailClosed"),
        impl.symbol("TestBuildLeasePlacementCapabilityOnly"),
    ]
}

onto.BindPipeline(ref.flow("sandbox_egress_and_acp")) {
    follows = onto.pipe_ref("pipes_and_filters_chain")
    bindings = {
        source = ref.component("acp_broker")
        stage_filter = onto.unit_ref("egress_gate_proxy")
        pipe = onto.datum_ref("session")
        sink = ref.component("nono")
    }
    preserves = [ref.invariant("egress_fail_closed_through_nono")]
    verified_by = [
        impl.symbol("TestHostNotAllowed"),
        impl.symbol("TestModelRequestThroughNono"),
    ]
}
