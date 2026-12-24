"""Pack: `wiring.di_boundaries` — Dependency Injection & Composition Root Boundaries.

References: Mark Seemann (Dependency Injection Principles, Practices, and Patterns).
- Any collaborator tagged `injectable` (Services, Data Mappers/Repositories, UnitOfWork, Ports)
  is obtained strictly through constructor/field/container injection via an interface contract.
- Direct concrete instantiation (`new Foo()`, `&Foo{}`) is restricted EXCLUSIVELY to the
  executable's `composition_root` (`main` / DI wire module).
- Eliminates hidden global singletons, service-locator anti-patterns, and inline repo construction.
"""
import onto

composition_root = onto.Archetype("composition_root") {
    pack = "wiring.di_boundaries"
    term_kind = "behavior"
    title = "Composition Root"
    statement = "Single bootstrap/wiring location near the executable entry point that constructs concrete implementations and wires the DI graph."
    avoid = ["service_locator", "global_registry", "lazy_singleton"]
}

di_port = onto.Archetype("di_port") {
    pack = "wiring.di_boundaries"
    term_kind = "contract"
    title = "Injectable Port / Interface"
    statement = "Abstract interface/protocol contract requested by callers through Dependency Injection."
    avoid = ["concrete_singleton"]
}

injectable = onto.Trait("injectable") {
    pack = "wiring.di_boundaries"
    title = "DI-Injectable Collaborator"
    statement = "Collaborator (Business Service, Data Mapper Repository, UnitOfWork, or External Port) provided exclusively via DI."
    applies_to = ["behavior", "contract"]
}

exclusive_construction = onto.Rule("di_only_composition_root_constructs_injectables") {
    pack = "wiring.di_boundaries"
    title = "Only Composition Root May Construct Concrete Injectables"
    statement = "Business services, controllers, and mappers must receive `injectable` collaborators via DI, never instantiate concretes inline."
    for_each = onto.Selector { traits = [onto.trait_ref("injectable")] }
    exclusive = [
        onto.ExclusiveCapability {
            predicate = "constructs"
            only_in = [onto.arch_ref("composition_root")]
            reason = "Centralizes dependency graph wiring, enables clean unit testing with fakes, and prevents hidden coupling."
        }
    ]
}

composition_root_no_domain_logic = onto.Rule("di_composition_root_wiring_only") {
    pack = "wiring.di_boundaries"
    title = "Composition Root Contains Wiring Only (No Domain Mutations)"
    statement = "The Composition Root wires dependencies and launches servers/workers without embedding business logic."
    for_each = onto.Selector { archetypes = [onto.arch_ref("composition_root")] }
    forbids = [
        onto.EdgeConstraint {
            predicate = "calls"
            target = onto.Selector { archetypes = [onto.arch_ref("data_mapper")] }
            reason = "Composition Root wires Data Mappers into Services; it never invokes persistence logic directly."
        }
    ]
}

di_boundaries_pattern = onto.Pattern("di_boundaries") {
    pack = "wiring.di_boundaries"
    title = "Dependency Injection & Composition Root"
    statement = "Isolates concrete instantiation to the Composition Root and requires interface-based injection everywhere else."
    composes_traits = [onto.trait_ref("injectable")]
    enforces_rules = [
        onto.rule_ref("di_only_composition_root_constructs_injectables"),
        onto.rule_ref("di_composition_root_wiring_only"),
    ]
}
