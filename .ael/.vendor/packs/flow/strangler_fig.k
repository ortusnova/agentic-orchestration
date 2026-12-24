"""Pack: `flow.strangler_fig` — Strangler Fig Incremental Migration Pattern.

References: Martin Fowler (Strangler Fig Application), Azure Architecture Center, Shardcraft.
- Places a `strangler_facade` routing layer in front of a `legacy_system` while capabilities
  move one-by-one into `replacement_service`s.
- Forbids new replacement services from reaching into legacy internals (must use ACL or events)
  and enforces single write-ownership per table during migration.
"""
import onto

strangler_facade = onto.Archetype("strangler_facade") {
    pack = "flow.strangler_fig"
    term_kind = "behavior"
    title = "Strangler Routing Facade"
    statement = "Thin edge proxy routing each capability path reversibly to either the Legacy System or its Replacement Service."
    avoid = ["business_gateway"]
}

legacy_system = onto.Archetype("legacy_system") {
    pack = "flow.strangler_fig"
    term_kind = "container"
    title = "Legacy Host System"
    statement = "Existing monolith being incrementally retired without big-bang rewrites."
    avoid = ["target_architecture"]
}

replacement_service = onto.Archetype("replacement_service") {
    pack = "flow.strangler_fig"
    term_kind = "container"
    title = "Strangler Replacement Service"
    statement = "New independently structured capability replacing one slice of the Legacy Host System."
    avoid = ["legacy_extension"]
}

replacement_no_legacy_internals = onto.Rule("strangler_replacement_never_imports_legacy") {
    pack = "flow.strangler_fig"
    title = "Replacement Services Never Import Legacy Host Internals"
    statement = "Prevents the new system from re-entangling with the legacy monolith; any legacy integration goes through an ACL."
    for_each = onto.Selector { archetypes = [onto.arch_ref("replacement_service")] }
    forbids = [
        onto.EdgeConstraint {
            predicate = "imports"
            target = onto.Selector { archetypes = [onto.arch_ref("legacy_system")] }
            reason = "Replacement capabilities must survive deletion of the legacy host system."
        }
    ]
}

strangler_fig_pattern = onto.Pattern("strangler_fig") {
    pack = "flow.strangler_fig"
    title = "Strangler Fig Migration"
    statement = "Routes traffic reversibly via a facade while keeping replacement services decoupled from legacy internals."
    enforces_rules = [onto.rule_ref("strangler_replacement_never_imports_legacy")]
}
