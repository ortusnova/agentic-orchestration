"""Pack: `structure.hexagonal` — Hexagonal Architecture (Ports & Adapters).

References: Alistair Cockburn, jMolecules Hexagonal, ArchUnit Onion/Hexagonal checks.
- The Application Core defines Driving (inbound) Ports and Driven (outbound) Ports.
- Primary/Driving Adapters call Driving Ports; Secondary/Driven Adapters implement Driven Ports.
- Core never depends on any Adapter; Adapters never depend on each other.
"""
import onto

hexagon_core = onto.Archetype("hexagon_core") {
    pack = "structure.hexagonal"
    term_kind = "container"
    applies_to_ael = ["component"]
    title = "Application Core (Hexagon)"
    statement = "Framework-free business core owning domain logic and declaring Driving and Driven Ports."
    avoid = ["infra_core", "framework_app"]
}

driving_port = onto.Archetype("driving_port") {
    pack = "structure.hexagonal"
    term_kind = "contract"
    applies_to_ael = ["interface"]
    title = "Driving (Primary / Inbound) Port"
    statement = "Use-case interface exposed by the Hexagon for external callers (HTTP, CLI, tests, message consumers)."
    avoid = ["controller_interface", "web_contract"]
}

driven_port = onto.Archetype("driven_port") {
    pack = "structure.hexagonal"
    term_kind = "contract"
    applies_to_ael = ["interface"]
    title = "Driven (Secondary / Outbound) Port"
    statement = "Abstract interface defined by the Hexagon for external dependencies (persistence, messaging, clocks, third-party APIs)."
    avoid = ["sql_client", "orm_model"]
}

driving_adapter = onto.Archetype("driving_adapter") {
    pack = "structure.hexagonal"
    term_kind = "behavior"
    title = "Driving (Primary) Adapter"
    statement = "Inbound edge adapter translating external protocols (HTTP, gRPC, CLI, queue) into calls on a Driving Port."
    avoid = ["domain_service", "use_case"]
}

driven_adapter = onto.Archetype("driven_adapter") {
    pack = "structure.hexagonal"
    term_kind = "behavior"
    title = "Driven (Secondary) Adapter"
    statement = "Outbound infrastructure adapter implementing a Driven Port (Postgres repo, Kafka publisher, SMTP client)."
    avoid = ["domain_logic", "business_service"]
}

hexagon_no_adapter_deps = onto.Rule("hexagon_core_depends_on_no_adapters") {
    pack = "structure.hexagonal"
    title = "Hexagon Core Never Imports Adapters"
    statement = "The core depends only on its own Ports, never on Driving or Driven Adapters."
    for_each = onto.Selector { archetypes = [onto.arch_ref("hexagon_core")] }
    forbids = [
        onto.EdgeConstraint {
            predicate = "imports"
            target = onto.Selector { archetypes = [onto.arch_ref("driving_adapter"), onto.arch_ref("driven_adapter")] }
            reason = "Hexagonal dependency rule: adapters depend inward on the core, never the reverse."
        }
    ]
}

adapters_isolated = onto.Rule("hexagonal_adapters_never_depend_on_each_other") {
    pack = "structure.hexagonal"
    title = "Adapters Are Mutually Isolated"
    statement = "Driving and Driven Adapters must never import one another directly."
    for_each = onto.Selector { archetypes = [onto.arch_ref("driving_adapter"), onto.arch_ref("driven_adapter")] }
    forbids = [
        onto.EdgeConstraint {
            predicate = "imports"
            target = onto.Selector {
                archetypes = [onto.arch_ref("driving_adapter"), onto.arch_ref("driven_adapter")]
                other_instance = True
            }
            reason = "All coordination between inbound and outbound adapters flows strictly through the Hexagon."
        }
    ]
}

driven_adapter_implements_port = onto.Rule("driven_adapter_must_implement_driven_port") {
    pack = "structure.hexagonal"
    title = "Every Driven Adapter Implements a Driven Port"
    statement = "Outbound adapters must implement an explicit Driven Port contract defined by the core."
    for_each = onto.Selector { archetypes = [onto.arch_ref("driven_adapter")] }
    allows = [
        onto.EdgeConstraint {
            predicate = "implements"
            target = onto.Selector { archetypes = [onto.arch_ref("driven_port")] }
            reason = "Driven adapters invert control by implementing core-owned driven ports."
        }
    ]
}

hexagonal_pattern = onto.Pattern("hexagonal") {
    pack = "structure.hexagonal"
    title = "Hexagonal Architecture (Ports & Adapters)"
    statement = "Isolates domain logic behind Driving and Driven Ports with strictly inward adapter dependencies."
    enforces_rules = [
        onto.rule_ref("hexagon_core_depends_on_no_adapters"),
        onto.rule_ref("hexagonal_adapters_never_depend_on_each_other"),
        onto.rule_ref("driven_adapter_must_implement_driven_port"),
    ]
}
