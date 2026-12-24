"""Pack: `structure.vertical_slice` — Vertical Slice Architecture (Feature-First).

References: Jimmy Bogard (Vertical Slice Architecture), ArchUnit Slice rules.
- Organizes code end-to-end by request/feature instead of horizontal technical layers.
- Every Feature Slice contains its own Request/Command/Query, Validator, and Handler.
- Minimizes coupling BETWEEN slices (slices must never import each other directly).
"""
import onto

feature_slice = onto.Archetype("feature_slice") {
    pack = "structure.vertical_slice"
    term_kind = "container"
    title = "Feature Slice"
    statement = "Self-contained vertical unit implementing one user request or capability end-to-end."
    avoid = ["service_layer", "shared_controller", "misc_utils"]
}

slice_request = onto.Archetype("slice_request") {
    pack = "structure.vertical_slice"
    term_kind = "signal"
    title = "Slice Command / Query"
    statement = "Typed input message representing the exact intent and payload of a single Feature Slice."
    avoid = ["shared_dto", "generic_payload"]
}

slice_validator = onto.Archetype("slice_validator") {
    pack = "structure.vertical_slice"
    term_kind = "behavior"
    title = "Slice Input Validator"
    statement = "Pure validation check guarding a Slice Command/Query before execution."
    avoid = ["inline_check", "controller_guard"]
}

slice_handler = onto.Archetype("slice_handler") {
    pack = "structure.vertical_slice"
    term_kind = "behavior"
    title = "Slice Handler"
    statement = "Single-purpose handler executing one Feature Slice from validated request to persistence and response."
    avoid = ["god_service", "crud_manager"]
}

slice_completeness = onto.Rule("vertical_slice_completeness") {
    pack = "structure.vertical_slice"
    title = "Every Feature Slice Has Request, Validator, and Handler"
    statement = "Each vertical slice must declare its typed request signal, validator, and handler."
    for_each = onto.Selector { archetypes = [onto.arch_ref("feature_slice")] }
    requires = [
        onto.CompanionRequirement { role = onto.arch_ref("slice_request"), relation = "accepts" }
        onto.CompanionRequirement { role = onto.arch_ref("slice_validator"), relation = "validates" }
        onto.CompanionRequirement { role = onto.arch_ref("slice_handler"), relation = "handles" }
    ]
}

slice_isolation = onto.Rule("vertical_slice_no_cross_imports") {
    pack = "structure.vertical_slice"
    title = "Feature Slices Never Import Each Other"
    statement = "Slices stay decoupled from sibling slices; cross-feature communication uses shared pure domain primitives or events."
    for_each = onto.Selector { archetypes = [onto.arch_ref("feature_slice")] }
    forbids = [
        onto.EdgeConstraint {
            predicate = "imports"
            target = onto.Selector { archetypes = [onto.arch_ref("feature_slice")], other_instance = True }
            reason = "Minimize coupling between vertical slices so changing one feature never breaks another."
        }
    ]
    acyclic = True
}

slice_validate_first = onto.Rule("vertical_slice_routes_through_validator") {
    pack = "structure.vertical_slice"
    title = "Slice Handler Routes Input Through Validator"
    statement = "Every slice handler validates incoming slice requests before applying state changes."
    for_each = onto.Selector { archetypes = [onto.arch_ref("slice_handler")] }
    must_route_through = [
        onto.RouteConstraint {
            destination = onto.Selector { archetypes = [onto.arch_ref("slice_request")], same_owner = True }
            via = [onto.arch_ref("slice_validator")]
            predicate = "calls"
            reason = "Input validation is an explicit, testable step inside each slice."
        }
    ]
}

vertical_slice_pattern = onto.Pattern("vertical_slice") {
    pack = "structure.vertical_slice"
    title = "Vertical Slice Architecture"
    statement = "Organizes capabilities as isolated feature slices with zero cross-slice imports."
    enforces_rules = [
        onto.rule_ref("vertical_slice_completeness"),
        onto.rule_ref("vertical_slice_no_cross_imports"),
        onto.rule_ref("vertical_slice_routes_through_validator"),
    ]
}
