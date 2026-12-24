"""Pack: `structure.layered_core` — Invisible Core Library + Thin Plumbing Frontends.

Enforces DRY across multi-surface applications (Web, CLI, Desktop, MCP, Workers):
- An installable `invisible_core` library owns all domain data, business logic services,
  and persistence mappers.
- Every `thin_frontend` executable (Web, CLI, Desktop, etc.) translates edge wire/flag/UI
  formats <-> Core data classes and delegates strictly to DI-injected Core services.
- Frontends are forbidden from owning business services, ORMs, or repositories directly.
"""
import onto

# --- Building-Block Archetypes ---

invisible_core = onto.Archetype("invisible_core") {
    pack = "structure.layered_core"
    term_kind = "container"
    applies_to_ael = ["component"]
    title = "Invisible Core Library"
    statement = "Installable package owning all canonical domain data, business logic services, and persistence mappers with zero UI/transport coupling."
    avoid = ["shared_utils", "common_helpers", "backend_misc"]
}

thin_frontend = onto.Archetype("thin_frontend") {
    pack = "structure.layered_core"
    term_kind = "container"
    applies_to_ael = ["component"]
    title = "Thin Plumbing Frontend"
    statement = "Executable surface (Web, CLI, Desktop, MCP) that only adapts edge I/O <-> Core data classes and delegates to DI-injected Core services."
    avoid = ["app_service", "fat_client", "standalone_backend"]
}

core_service = onto.Archetype("core_service") {
    pack = "structure.layered_core"
    term_kind = "behavior"
    title = "Core Business Service"
    statement = "Single-responsibility business logic unit living exclusively in the Invisible Core and shared across all frontends."
    avoid = ["controller_logic", "route_helper", "manager"]
}

frontend_controller = onto.Archetype("frontend_controller") {
    pack = "structure.layered_core"
    term_kind = "behavior"
    title = "Frontend Controller / Command"
    statement = "Thin edge entrypoint (HTTP controller, CLI command, UI action) that decodes input, calls a Core Service via DI, and renders output."
    avoid = ["business_handler", "db_route"]
}

frontend_view = onto.Archetype("frontend_view") {
    pack = "structure.layered_core"
    term_kind = "behavior"
    title = "Frontend View / Renderer"
    statement = "Presentation component rendering Wire/ViewModel data without invoking persistence or domain mutations directly."
    avoid = ["smart_template", "db_view"]
}

# --- Structural & DRY Rules ---

core_stays_frontend_agnostic = onto.Rule("layered_core_stays_frontend_agnostic") {
    pack = "structure.layered_core"
    title = "Invisible Core Never Imports Frontends"
    statement = "The core library must never import controllers, views, HTTP servers, or CLI frameworks."
    for_each = onto.Selector { archetypes = [onto.arch_ref("invisible_core")] }
    forbids = [
        onto.EdgeConstraint {
            predicate = "imports"
            target = onto.Selector {
                archetypes = [
                    onto.arch_ref("thin_frontend"),
                    onto.arch_ref("frontend_controller"),
                    onto.arch_ref("frontend_view"),
                ]
            }
            reason = "Core library must remain reusable across any frontend (Web, CLI, Desktop, Worker)."
        }
    ]
}

frontends_own_no_core_logic = onto.Rule("thin_frontends_forbid_domain_logic") {
    pack = "structure.layered_core"
    title = "Thin Frontends Forbid Business Services & Data Mappers"
    statement = "Frontends are pure plumbing and must never define Core Services, Disk Formats, or Data Mappers locally."
    for_each = onto.Selector {
        archetypes = [onto.arch_ref("frontend_controller"), onto.arch_ref("frontend_view")]
        in_container_archetype = onto.arch_ref("thin_frontend")
    }
    forbids = [
        onto.EdgeConstraint {
            predicate = "imports"
            target = onto.Selector { archetypes = [onto.arch_ref("disk_format"), onto.arch_ref("data_mapper")] }
            reason = "Frontends must never query databases or repositories directly; delegate to a Core Service."
        }
    ]
    must_route_through = [
        onto.RouteConstraint {
            destination = onto.Selector { term_kinds = ["data"] }
            via = [onto.arch_ref("core_service")]
            predicate = "calls"
            reason = "All state mutations and domain logic must live once in core_service (DRY)."
        }
    ]
}

layered_core_pattern = onto.Pattern("layered_core") {
    pack = "structure.layered_core"
    title = "Invisible Core + Thin Frontends"
    statement = "Centralizes all business logic in an installable core library and enforces thin delegation in every executable frontend."
    enforces_rules = [
        onto.rule_ref("layered_core_stays_frontend_agnostic"),
        onto.rule_ref("thin_frontends_forbid_domain_logic"),
    ]
}
