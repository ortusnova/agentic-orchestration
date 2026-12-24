"""Pack: `structure.modular_monolith` — Modular Monolith (Bounded Modules).

References: Spring Modulith, Shopify Packwerk, ArchUnit / dependency-cruiser module boundaries.
- Single deployable partitioned by business capability into independent Modules.
- Each Module exposes a small `module_api` facade and keeps everything else `module_internal`.
- Cross-module access is allowed ONLY via `module_api` (or async domain events), never `module_internal`.
- Module dependency graph must be strictly acyclic; each module owns its own tables/state.
"""
import onto

business_module = onto.Archetype("business_module") {
    pack = "structure.modular_monolith"
    term_kind = "container"
    title = "Bounded Business Module"
    statement = "Self-contained business capability inside a single deployable with an explicit public API and private internals."
    avoid = ["shared_package", "technical_layer", "common"]
}

module_api = onto.Archetype("module_api") {
    pack = "structure.modular_monolith"
    term_kind = "contract"
    title = "Module Public API Facade"
    statement = "Narrow exported surface (functions, interfaces, DTOs, events) that sibling modules are allowed to import."
    avoid = ["barrel_everything", "raw_internal_export"]
}

module_internal = onto.Archetype("module_internal") {
    pack = "structure.modular_monolith"
    term_kind = "container"
    title = "Module Private Internals"
    statement = "Encapsulated implementation, domain logic, and persistence owned solely by its enclosing Business Module."
    avoid = ["shared_internals", "cross_module_repo"]
}

encapsulate_module_internals = onto.Rule("modular_monolith_private_internals") {
    pack = "structure.modular_monolith"
    title = "Other Modules Never Import Private Internals"
    statement = "Code outside a Business Module may only import its Module Public API, never its Module Private Internals."
    for_each = onto.Selector { archetypes = [onto.arch_ref("business_module")] }
    requires = [
        onto.CompanionRequirement { role = onto.arch_ref("module_api"), relation = "exposes" }
    ]
    forbids = [
        onto.EdgeConstraint {
            predicate = "imports"
            target = onto.Selector { archetypes = [onto.arch_ref("module_internal")], other_instance = True }
            reason = "Cross-module imports must go strictly through the target module's public `module_api`."
        }
    ]
    acyclic = True
}

modular_monolith_pattern = onto.Pattern("modular_monolith") {
    pack = "structure.modular_monolith"
    title = "Modular Monolith"
    statement = "Enforces public API encapsulation, private internals, and an acyclic dependency graph across business modules."
    enforces_rules = [onto.rule_ref("modular_monolith_private_internals")]
}
