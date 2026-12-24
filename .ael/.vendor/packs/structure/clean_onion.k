"""Pack: `structure.clean_onion` — Clean Architecture / Onion Concentric Rings.

References: Robert C. Martin (Clean Architecture), Jeffrey Palermo (Onion Architecture), ArchUnit Onion API.
- Concentric rings: Domain Entities (innermost) <- Use Cases / Application <- Interface Adapters <- Frameworks & Drivers.
- Strict Inward Dependency Rule: inner rings never reference outer rings.
"""
import onto

ring_entities = onto.Archetype("ring_entities") {
    pack = "structure.clean_onion"
    term_kind = "container"
    title = "Enterprise / Domain Entities Ring"
    statement = "Innermost ring containing pure domain entities, value objects, and domain invariants with zero external dependencies."
    avoid = ["orm_models", "dto_layer"]
}

ring_use_cases = onto.Archetype("ring_use_cases") {
    pack = "structure.clean_onion"
    term_kind = "container"
    title = "Use Cases (Interactors / Application) Ring"
    statement = "Application-specific business workflows orchestrating Domain Entities through abstract gateway interfaces."
    avoid = ["controllers", "web_services"]
}

ring_interface_adapters = onto.Archetype("ring_interface_adapters") {
    pack = "structure.clean_onion"
    term_kind = "container"
    title = "Interface Adapters Ring"
    statement = "Controllers, presenters, and persistence gateways converting between outer framework shapes and Use Case input/output models."
    avoid = ["domain_core", "use_case_logic"]
}

ring_frameworks = onto.Archetype("ring_frameworks") {
    pack = "structure.clean_onion"
    term_kind = "container"
    title = "Frameworks & Drivers Ring"
    statement = "Outermost glue ring hosting web servers, database drivers, UI frameworks, and main/DI wiring."
    avoid = ["business_rules"]
}

entities_pure = onto.Rule("clean_entities_ring_innermost") {
    pack = "structure.clean_onion"
    title = "Entities Ring Has Zero Outward Dependencies"
    statement = "Domain Entities never import Use Cases, Interface Adapters, or Frameworks."
    for_each = onto.Selector { archetypes = [onto.arch_ref("ring_entities")] }
    forbids = [
        onto.EdgeConstraint {
            predicate = "imports"
            target = onto.Selector {
                archetypes = [
                    onto.arch_ref("ring_use_cases"),
                    onto.arch_ref("ring_interface_adapters"),
                    onto.arch_ref("ring_frameworks"),
                ]
            }
            reason = "Dependency Rule: source code dependencies may only point inward."
        }
    ]
}

use_cases_inward_only = onto.Rule("clean_use_cases_inward_only") {
    pack = "structure.clean_onion"
    title = "Use Cases Depend Only Inward on Entities"
    statement = "Use Cases never import Interface Adapters or Frameworks."
    for_each = onto.Selector { archetypes = [onto.arch_ref("ring_use_cases")] }
    forbids = [
        onto.EdgeConstraint {
            predicate = "imports"
            target = onto.Selector {
                archetypes = [onto.arch_ref("ring_interface_adapters"), onto.arch_ref("ring_frameworks")]
            }
            reason = "Use Cases must stay independent of delivery frameworks and database drivers."
        }
    ]
}

adapters_no_frameworks_leak = onto.Rule("clean_adapters_no_frameworks_coupling") {
    pack = "structure.clean_onion"
    title = "Interface Adapters Never Import Outer Frameworks Ring"
    statement = "Interface Adapters convert data without pulling in top-level framework bootstrap or driver internals."
    for_each = onto.Selector { archetypes = [onto.arch_ref("ring_interface_adapters")] }
    forbids = [
        onto.EdgeConstraint {
            predicate = "imports"
            target = onto.Selector { archetypes = [onto.arch_ref("ring_frameworks")] }
            reason = "Frameworks & Drivers sit strictly outside Interface Adapters."
        }
    ]
}

clean_onion_pattern = onto.Pattern("clean_onion") {
    pack = "structure.clean_onion"
    title = "Clean / Onion Concentric Rings"
    statement = "Enforces strict inward-only dependencies across Entities, Use Cases, Interface Adapters, and Frameworks."
    enforces_rules = [
        onto.rule_ref("clean_entities_ring_innermost"),
        onto.rule_ref("clean_use_cases_inward_only"),
        onto.rule_ref("clean_adapters_no_frameworks_coupling"),
    ]
}
