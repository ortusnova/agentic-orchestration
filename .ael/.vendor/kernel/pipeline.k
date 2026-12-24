"""Layer 1: Information-Flow Pattern Templates (`Pipeline`, `Stage`, `BindPipeline`).

Complements core `ael.Flow` cleanly without duplicating it:
- `ael.Flow` models a **concrete flow** in a specific repository.
- `onto.Pipeline` defines a **reusable multi-stage choreography template** (Transactional Outbox,
  Idempotent Inbox, Saga with Compensations, CQRS Projection, Pipes & Filters, MVU loop).
- `onto.BindPipeline(ref.flow(...))` binds a concrete `ael.Flow` to a reusable `onto.Pipeline`,
  mapping participant slots to real AEL/ontology entities and pinning `verified_by` regression tests.
"""
import ael
import ael.impl

type BoundaryKind = "same_transaction" | "async_handoff" | "pure_in_memory" | "process_boundary" | "network_hop"

schema Stage:
    """One ordered step inside an information-flow `Pipeline` template."""
    id: str
    actor: ArchetypeRef # Role executing this stage (e.g. `core_service`, `outbox_relay`, `pipe_filter`, `mvu_update`).
    boundary?: BoundaryKind # Execution/consistency boundary governing this stage.
    consumes?: [ArchetypeRef] # Data or signal archetypes read/accepted by this stage.
    produces?: [ArchetypeRef] # Data or signal archetypes emitted/written by this stage.
    must_co_occur?: [str] # Operations that must commit atomically within `boundary` (e.g. domain write + outbox insert).
    compensation?: str # Required undo/rollback action if a later stage fails (e.g. Saga step compensation).
    guarantees?: str # Present-tense invariant established at the end of this stage.

    check:
        len(id) > 0, "Stage id must be non-empty"

schema Pipeline[slug: str]:
    """Reusable multi-stage information-flow template with anti-shortcut rules and verification contracts."""
    id: str = slug
    title: str
    statement: str
    participants: {str: ArchetypeRef} # Named participant slots bound to archetypes (overridable per repo).
    stages: [Stage] # Ordered pipeline stages.
    forbid_shortcuts?: [EdgeConstraint] # Direct jumps prohibited across stages (e.g. producer -> broker dual-write).
    required_verifiers?: [str] # Descriptions of mandatory tests (e.g. "rollback leaves zero outbox rows").
    pack?: str

    check:
        len(id) > 0, "Pipeline id must be non-empty"
        len(stages) >= 2, "Pipeline must declare at least two ordered stages"
        len(participants) > 0, "Pipeline must declare named participant slots"

schema BindPipeline[ref: ael.FlowRef]:
    """Binds a concrete core `ael.Flow` to a reusable `onto.Pipeline` template and its test verifiers."""
    flow: ael.FlowRef = ref
    id: str = "${flow.id}::pipeline"
    follows: PipelineRef # The reusable Pipeline pattern this concrete ael.Flow conforms to.
    bindings: {str: AnyRef} # Maps Pipeline `participants` keys to concrete AEL/ontology entities in this repo.
    preserves?: [ael.InvariantRef] # Core AEL Invariants upheld by this bound pipeline.
    verified_by?: [impl.Symbol | impl.File | impl.Label] # Concrete tests satisfying `Pipeline.required_verifiers`.

    check:
        len(bindings) > 0, "BindPipeline must bind at least one participant slot"
