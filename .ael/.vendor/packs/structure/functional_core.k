"""Pack: `structure.functional_core` — Functional Core, Imperative Shell (FCIS).

References: Gary Bernhardt (Boundaries), Functional Software Architecture.
- Functional Core: 100% pure functions + immutable values; zero IO, DB, network, clock, or RNG.
- Imperative Shell: thin outer orchestrator reading IO, feeding values into Core, and executing
  the returned effect plans/state updates.
"""
import onto

functional_core = onto.Archetype("functional_core") {
    pack = "structure.functional_core"
    term_kind = "container"
    title = "Functional Core"
    statement = "Pure, deterministic domain logic operating strictly on immutable values with zero IO, clock, or randomness."
    avoid = ["stateful_service", "io_core"]
}

imperative_shell = onto.Archetype("imperative_shell") {
    pack = "structure.functional_core"
    term_kind = "container"
    title = "Imperative Shell"
    statement = "Thin impure boundary reading external IO, invoking pure Functional Core transitions, and applying returned effect plans."
    avoid = ["business_orchestrator", "fat_shell"]
}

effect_plan = onto.Archetype("effect_plan") {
    pack = "structure.functional_core"
    term_kind = "signal"
    title = "Effect Plan (Pure Description)"
    statement = "Immutable data value returned by the Functional Core describing side effects for the Imperative Shell to execute."
    avoid = ["callback", "inline_side_effect"]
}

fcis_core_purity = onto.Rule("fcis_core_forbids_shell_and_io") {
    pack = "structure.functional_core"
    title = "Functional Core Never Imports Shell or Impure IO"
    statement = "Core functions depend only on their arguments and immutable values; they never invoke the shell or external IO."
    for_each = onto.Selector { archetypes = [onto.arch_ref("functional_core")] }
    forbids = [
        onto.EdgeConstraint {
            predicate = "imports"
            target = onto.Selector { archetypes = [onto.arch_ref("imperative_shell")] }
            reason = "Dependencies point strictly from Imperative Shell -> Functional Core."
        }
        onto.EdgeConstraint {
            predicate = "calls"
            target = onto.Selector { term_kinds = ["contract"] }
            patterns = ["*clock*", "*now*", "*rand*", "*http*", "*sql*", "*fs*"]
            reason = "Pass time, entropy, and loaded state into the Functional Core as plain values."
        }
    ]
}

fcis_flow = onto.Pipeline("fcis_value_flow") {
    pack = "structure.functional_core"
    title = "FCIS Value-In / Effect-Plan-Out Pipeline"
    statement = "Shell loads raw inputs, passes pure values to Core transition, and commits returned state + effect plans."
    participants = {
        shell = onto.arch_ref("imperative_shell")
        core = onto.arch_ref("functional_core")
        effects = onto.arch_ref("effect_plan")
    }
    stages = [
        onto.Stage {
            id = "load_and_parse"
            actor = onto.arch_ref("imperative_shell")
            boundary = "process_boundary"
            guarantees = "Untrusted bytes and DB rows are parsed into canonical immutable values."
        }
        onto.Stage {
            id = "pure_transition"
            actor = onto.arch_ref("functional_core")
            boundary = "pure_in_memory"
            produces = [onto.arch_ref("effect_plan")]
            guarantees = "Deterministic transition computes next state and Effect Plan with zero side effects."
        }
        onto.Stage {
            id = "commit_effects"
            actor = onto.arch_ref("imperative_shell")
            boundary = "same_transaction"
            consumes = [onto.arch_ref("effect_plan")]
            guarantees = "Shell persists state and executes or enqueues described effects."
        }
    ]
    required_verifiers = [
        "Core decision transitions are unit-tested deterministically without mocks, DBs, or clocks.",
    ]
}

functional_core_pattern = onto.Pattern("functional_core") {
    pack = "structure.functional_core"
    title = "Functional Core / Imperative Shell"
    statement = "Separates deterministic pure domain computation from thin imperative side-effect execution."
    enforces_rules = [onto.rule_ref("fcis_core_forbids_shell_and_io")]
    enforces_pipelines = [onto.pipe_ref("fcis_value_flow")]
}
