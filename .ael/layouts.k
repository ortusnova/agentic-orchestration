"""Layer 2 Naming Policy, Component Directory Layouts & Go Realizations for Agentic Orchestration (ao).

Bridges Layer 0 vocabulary (`Term.avoid` in `.ael/vocab.k`) and Layer 1 multi-tenant UoW
archetypes (`.ael/ontology.k`) to deterministic Go file layouts, forbidden imports,
forbidden annotations, append-only method bans, and migration asset pairings.
"""
import ael
import ael.ref
import onto
import arch_packs.layout.anti_sprawl as hygiene
import arch_packs.layout.package_by_layer as pbl
import arch_packs.layout.test_pairing as test_pair

# ============================================================================
# 1. Canonical Go Naming Policy
# ============================================================================

onto.NamingPolicy("ao_go_canonical_naming") {
    stack = "go"
    title = "AO Control-Plane & Library Canonical Go Naming Policy"
    statement = "Auto-derives forbidden code stems from Term.avoid and blocks generic dumping-ground packages, DAO/ActiveRecord anti-patterns, and unscoped DB helpers."
    derive_from_avoid = True
    check_targets = ["filename", "dir", "type_decl", "func_decl"]
    allow_stems = ["HttpClient"]
    forbid_stems = [
        "Util",
        "Utils",
        "Helper",
        "Helpers",
        "Misc",
        "Common",
        "DAO",
        "ActiveRecord",
    ]
    case_rules = {
        filename = "snake_case"
        type_decl = "PascalCase"
    }
}

# ============================================================================
# 2. Component Layouts (Refining `impl.Bind.owns` Territories)
# ============================================================================

onto.Layout(ref.component("api_domain")) {
    follows = "package_by_layer"
    naming_policy = "ao_go_canonical_naming"
    strict_tree = True
    forbid_paths = ["**/utils/**", "**/helpers/**", "**/misc/**", "**/common/**"]
    slots = [
        onto.Slot {
            id = "domain_data_classes"
            archetypes = [onto.arch_ref("data_class")]
            path_template = "control-plane/internal/api/domain/{group:snake}.go"
            vocabulary = "open"
            forbid_annotations = ["db:", "gorm:"]
            forbid_imports = [
                "database/sql",
                "github.com/jackc/pgx/*",
                "modernc.org/sqlite",
                "net/http",
            ]
        }
    ]
}

onto.Layout(ref.component("api_store_system")) {
    follows = "package_by_layer"
    naming_policy = "ao_go_canonical_naming"
    strict_tree = True
    forbid_paths = ["**/utils/**", "**/helpers/**", "**/misc/**"]
    public_entrypoints = ["control-plane/internal/api/store/store.go"]
    slots = [
        onto.Slot {
            id = "uow_root_store"
            archetypes = [onto.arch_ref("uow_transaction_boundary")]
            path_template = "control-plane/internal/api/store/{name:snake}.go"
            vocabulary = "open"
        }
        onto.Slot {
            id = "system_repositories"
            archetypes = [onto.arch_ref("system_registry_store")]
            path_template = "control-plane/internal/api/store/system/{repo:snake}.go"
            vocabulary = "compound"
        }
    ]
}

onto.Layout(ref.component("api_store_tenant")) {
    follows = "package_by_layer"
    naming_policy = "ao_go_canonical_naming"
    strict_tree = True
    forbid_paths = ["**/utils/**", "**/helpers/**", "**/misc/**"]
    slots = [
        onto.Slot {
            id = "tenant_repositories"
            archetypes = [onto.arch_ref("tenant_repository_store"), onto.arch_ref("disk_format")]
            path_template = "control-plane/internal/api/store/tenant/{repo:snake}.go"
            symbol_templates = ["*{name:pascal}Repo"]
            vocabulary = "compound"
            forbid_methods = ["BeginTx", "Commit", "Rollback"]
            asset_globs = [
                "control-plane/internal/api/store/migrations/postgres/*.sql",
                "control-plane/internal/api/store/migrations/sqlite/*.sql",
            ]
        }
        onto.Slot {
            id = "tenant_sql_migrations"
            archetypes = [onto.arch_ref("disk_format")]
            asset_globs = [
                "control-plane/internal/api/store/migrations/postgres/*.sql",
                "control-plane/internal/api/store/migrations/sqlite/*.sql",
            ]
            vocabulary = "open"
        }
    ]
}

onto.Layout(ref.component("api_service")) {
    follows = "package_by_layer"
    naming_policy = "ao_go_canonical_naming"
    strict_tree = True
    forbid_paths = ["**/utils/**", "**/helpers/**", "**/misc/**", "**/common/**"]
    slots = [
        onto.Slot {
            id = "injectable_core_services"
            archetypes = [onto.arch_ref("core_service"), onto.arch_ref("control_plane_feature")]
            path_template = "control-plane/internal/api/service/{name:snake}.go"
            vocabulary = "open"
            forbid_imports = [
                "database/sql",
                "github.com/jackc/pgx/*",
                "modernc.org/sqlite",
                "net/http",
                "github.com/ortusnova/agentic-orchestration/control-plane/internal/api/http",
            ]
        }
    ]
}

onto.Layout(ref.component("ao_admin")) {
    follows = "package_by_layer"
    naming_policy = "ao_go_canonical_naming"
    strict_tree = True
    forbid_paths = ["**/utils/**", "**/helpers/**", "**/misc/**", "**/common/**"]
    slots = [
        onto.Slot {
            id = "pre_http_server_admin"
            archetypes = [onto.arch_ref("control_plane_feature")]
            path_template = "control-plane/internal/admin/{name:snake}.go"
            vocabulary = "open"
            forbid_imports = [
                "database/sql",
                "github.com/jackc/pgx/*",
                "modernc.org/sqlite",
                "net/http",
                "github.com/ortusnova/agentic-orchestration/control-plane/internal/api/http",
            ]
        }
    ]
}

onto.Layout(ref.component("api_http")) {
    follows = "package_by_layer"
    naming_policy = "ao_go_canonical_naming"
    strict_tree = True
    forbid_paths = ["**/utils/**", "**/helpers/**", "**/misc/**", "**/common/**"]
    slots = [
        onto.Slot {
            id = "http_wire_handlers"
            archetypes = [onto.arch_ref("frontend_controller"), onto.arch_ref("wire_format")]
            path_template = "control-plane/internal/api/http/{name:snake}.go"
            vocabulary = "open"
            forbid_imports = [
                "database/sql",
                "github.com/jackc/pgx/*",
                "modernc.org/sqlite",
            ]
        }
    ]
}

onto.Layout(ref.component("workclass_policy")) {
    follows = "anti_sprawl"
    naming_policy = "ao_go_canonical_naming"
    forbid_paths = ["**/utils/**", "**/helpers/**", "**/misc/**"]
    slots = [
        onto.Slot {
            id = "workclass_policy_go"
            archetypes = [onto.arch_ref("pure_leaf_library")]
            path_template = "pkg/workclass/{name:snake}.go"
            asset_globs = ["pkg/workclass/presets/*.json"]
            forbid_imports = ["database/sql", "github.com/jackc/pgx/*", "github.com/hatchet-dev/hatchet"]
        }
    ]
}

onto.Layout(ref.component("openspec")) {
    follows = "anti_sprawl"
    naming_policy = "ao_go_canonical_naming"
    forbid_paths = ["**/utils/**", "**/helpers/**", "**/misc/**"]
    slots = [
        onto.Slot {
            id = "openspec_parser_go"
            archetypes = [onto.arch_ref("pure_leaf_library")]
            path_template = "pkg/openspec/{name:snake}.go"
            forbid_imports = ["database/sql", "github.com/jackc/pgx/*", "github.com/hatchet-dev/hatchet"]
        }
    ]
}

onto.Layout(ref.component("cp_ports")) {
    follows = "anti_sprawl"
    naming_policy = "ao_go_canonical_naming"
    strict_tree = True
    forbid_paths = ["**/utils/**", "**/helpers/**", "**/misc/**", "**/common/**"]
    slots = [
        onto.Slot {
            id = "control_plane_port_contracts"
            archetypes = [onto.arch_ref("pure_leaf_library")]
            path_template = "control-plane/internal/ports/{name:snake}.go"
            vocabulary = "open"
            forbid_imports = [
                "database/sql",
                "github.com/jackc/pgx/*",
                "modernc.org/sqlite",
                "github.com/hatchet-dev/hatchet",
            ]
        }
    ]
}

onto.Layout(ref.component("cp_forge")) {
    follows = "anti_sprawl"
    naming_policy = "ao_go_canonical_naming"
    strict_tree = True
    forbid_paths = ["**/utils/**", "**/helpers/**", "**/misc/**"]
    slots = [
        onto.Slot {
            id = "forge_provider_adapters"
            archetypes = [onto.arch_ref("control_plane_feature")]
            path_template = "control-plane/internal/forge/{name:snake}.go"
            vocabulary = "open"
            forbid_imports = [
                "database/sql",
                "github.com/jackc/pgx/*",
                "modernc.org/sqlite",
                "github.com/hatchet-dev/hatchet",
            ]
        }
    ]
}

onto.Layout(ref.component("cp_orchestrator")) {
    follows = "anti_sprawl"
    naming_policy = "ao_go_canonical_naming"
    strict_tree = True
    forbid_paths = ["**/utils/**", "**/helpers/**", "**/misc/**"]
    slots = [
        onto.Slot {
            id = "orchestrator_adapters"
            archetypes = [onto.arch_ref("control_plane_feature")]
            path_template = "control-plane/internal/orchestrator/{name:snake}.go"
            vocabulary = "open"
            forbid_imports = [
                "database/sql",
                "github.com/jackc/pgx/*",
                "modernc.org/sqlite",
            ]
        }
    ]
}

onto.Layout(ref.component("worker_protocol")) {
    follows = "anti_sprawl"
    naming_policy = "ao_go_canonical_naming"
    forbid_paths = ["**/utils/**", "**/helpers/**", "**/misc/**"]
    slots = [
        onto.Slot {
            id = "worker_fabric_contracts"
            archetypes = [onto.arch_ref("pure_leaf_library")]
            path_template = "worker-daemon/internal/fabric/{name:snake}.go"
            vocabulary = "open"
            forbid_imports = [
                "database/sql",
                "github.com/jackc/pgx/*",
                "modernc.org/sqlite",
                "github.com/ortusnova/agentic-orchestration/pkg/workclass",
            ]
        }
        onto.Slot {
            id = "worker_protocol_leaf"
            archetypes = [onto.arch_ref("pure_leaf_library")]
            path_template = "worker-daemon/internal/protocol/{name:snake}.go"
            vocabulary = "open"
            forbid_imports = [
                "database/sql",
                "github.com/jackc/pgx/*",
                "modernc.org/sqlite",
            ]
        }
    ]
}

# ============================================================================
# 3. Go Stack Realizations (Binding Archetypes & Traits to Concrete Code Checks)
# ============================================================================

onto.Realization("go_ao_data_class") {
    stack = "go"
    target_archetype = onto.arch_ref("data_class")
    in_component = ref.component("api_domain")
    statement = "Pure Go domain structs in `api_domain` carry zero SQL/ORM tags or DB/HTTP imports."
    slot = onto.Slot {
        path_template = "control-plane/internal/api/domain/{group:snake}.go"
        symbol_templates = ["{name:pascal}"]
        forbid_annotations = ["db:", "gorm:"]
        forbid_imports = ["database/sql", "github.com/jackc/pgx/*", "modernc.org/sqlite", "net/http"]
    }
}

onto.Realization("go_ao_uow_store") {
    stack = "go"
    target_archetype = onto.arch_ref("uow_transaction_boundary")
    in_component = ref.component("api_store_system")
    statement = "Root `Store` exposes `System`, `Read`, and `WithTx` over `DBTX` with Postgres `set_config('app.tenant_id', $1, true)`."
    slot = onto.Slot {
        path_template = "control-plane/internal/api/store/{name:snake}.go"
        exports = ["Store", "DBTX", "Repos", "SystemRepos"]
    }
}

onto.Realization("go_ao_tenant_mapper") {
    stack = "go"
    target_archetype = onto.arch_ref("tenant_repository_store")
    when_traits = [onto.trait_ref("tenant_scoped")]
    in_component = ref.component("api_store_tenant")
    statement = "Per-entity tenant repositories execute on injected `DBTX` with unexported `tenantID`, never calling `BeginTx`."
    slot = onto.Slot {
        path_template = "control-plane/internal/api/store/tenant/{repo:snake}.go"
        symbol_templates = ["{name:pascal}Repo"]
        forbid_methods = ["BeginTx", "Commit", "Rollback"]
        asset_globs = [
            "control-plane/internal/api/store/migrations/postgres/*.sql",
            "control-plane/internal/api/store/migrations/sqlite/*.sql",
        ]
    }
}

# NOTE (tracked for Phase 3 repo split): This realization is intentionally gated
# on `when_traits = [append_only]`, which currently matches zero repos because
# existing tenant repositories co-locate append-only tables (`approval_audit`,
# `ao_gate_audit`, `forge_webhook_events`, `interactive_session_events`,
# `usage_records`) alongside mutable tables (`hitl_approvals`, `forge_sync_state`,
# `sessions`, `session_grants`, `quota_windows`). Until Phase 3 splits dedicated
# append-only repositories out of mixed repos, immutability is enforced at the
# PostgreSQL layer via BEFORE UPDATE/DELETE/TRUNCATE triggers and dynamic RLS/trigger
# tests (`postgres_rls_all_tables_test.go`).
onto.Realization("go_ao_append_only_mapper") {
    stack = "go"
    target_archetype = onto.arch_ref("tenant_repository_store")
    when_traits = [onto.trait_ref("append_only")]
    in_component = ref.component("api_store_tenant")
    statement = "Append-only audit and metering repositories (`approval_audit`, `ao_gate_audit`, `forge_webhook_events`, `interactive_session_events`, `usage_records`) forbid Update/Delete methods."
    slot = onto.Slot {
        path_template = "control-plane/internal/api/store/tenant/{repo:snake}.go"
        forbid_methods = ["Update*", "Delete*", "Remove*", "Mutate*"]
    }
}

onto.Realization("go_ao_system_mapper") {
    stack = "go"
    target_archetype = onto.arch_ref("system_registry_store")
    when_traits = [onto.trait_ref("system_scoped")]
    in_component = ref.component("api_store_system")
    statement = "System repositories manage global `tenants`, `tenant_memberships`, and `control_tokens` inside `Store.System`."
    slot = onto.Slot {
        path_template = "control-plane/internal/api/store/system/{repo:snake}.go"
        symbol_templates = ["{name:pascal}Repo"]
    }
}

onto.Realization("go_ao_wire_format") {
    stack = "go"
    target_archetype = onto.arch_ref("wire_format")
    in_component = ref.component("api_http")
    statement = "HTTP handlers and JSON DTOs in `api_http` never import SQL drivers or couple directly to DB schemas."
    slot = onto.Slot {
        path_template = "control-plane/internal/api/http/{name:snake}.go"
        forbid_imports = ["database/sql", "github.com/jackc/pgx/*", "modernc.org/sqlite"]
    }
}
