"""Layer 1: Additive Integration with AEL 0.3.0 (`Play`, `Datum`, `Unit`, `Signal`, `Relation`, `Pattern`).

Zero duplication of core AEL entities:
- Use `onto.Play(ref.component(...))` (or `ref.interface(...)`, `ref.state(...)`, `ref.operation(...)`,
  `ref.flow(...)`) to attach `Archetype`s, `Trait`s, `Pattern`s, and typed `Relation`s directly onto
  existing AEL 0.3.0 entities — the exact same attachment model as `security.Label` and `impl.Bind`.
- Use `onto.Datum`, `onto.Unit`, and `onto.Signal` ONLY for the fine-grained domain concepts
  that AEL 0.3.0 core intentionally does not model (canonical domain data & relationships,
  single-responsibility services/mappers/handlers inside a component, and discrete domain events/commands).
"""
import ael
import ael.impl

type Cardinality = "1" | "0..1" | "0..*" | "1..*" | "n..m"

# Any entity in either core AEL or the additive ontology layer can be linked by a Relation.
type AnyRef = ael.Ref | OntoRef

# Core AEL entities that can play architectural Archetypes via `onto.Play`.
type PlayTarget = ael.ComponentRef | ael.InterfaceRef | ael.StateRef | ael.OperationRef | ael.FlowRef | ael.ConfigRef

schema Relation:
    """User-named directed relationship linking any core AEL entity or ontology domain entity."""
    verb: str # Open vocabulary verb (e.g. "belongs_to", "delegates_to", "injects", "emits", "maps", "wraps").
    target: AnyRef
    cardinality?: Cardinality
    via?: str # Optional intermediate role, key, or contract mediating this relation.
    note?: str

    check:
        len(verb.strip()) > 0, "Relation verb must be non-empty"

schema Play[ref: PlayTarget]:
    """Attaches `Archetype`s, `Trait`s, `Pattern`s, and `Relation`s to an existing AEL 0.3.0 entity.

    Mirrors `security.Label` and `impl.Bind`: multiple `onto.Play` blocks on the same `target`
    merge deterministically without altering or duplicating the underlying `ael.Component`,
    `ael.Interface`, `ael.State`, `ael.Operation`, or `ael.Flow`.
    """
    target: PlayTarget = ref
    id: str = "${target.kind}.${target.id}"
    roles?: [ArchetypeRef] # Archetypes played by this core AEL entity.
    traits?: [TraitRef] # Composable traits attached to this core AEL entity.
    patterns?: [PatternRef] # Named Style Patterns enforced on this entity (and its subtree for Components).
    relates?: [Relation] # Typed architectural relations to other AEL or ontology entities.
    overrides?: {str: {str: any}} # Pragmatic per-trait/per-rule escape hatches.

    check:
        (roles and len(roles) > 0) or (traits and len(traits) > 0) or (patterns and len(patterns) > 0) or (relates and len(relates) > 0), "onto.Play must declare at least one of roles, traits, patterns, or relates"

schema Datum[slug: str](Term):
    """Canonical domain data concept (unifies cleanly with `packs.data.Entity`).

    Captures domain nouns (`Story`, `ApprovalRecord`, `Principal`, `Pedido`), their canonical
    relationships, and the composable representation traits (`has_data_class`, `has_wire_format`,
    `has_disk_format`, `append_only`, etc.) that project them across AEL Components.
    """
    term_kind = "data"
    owner?: ael.ComponentRef # Authoritative AEL Component owning the canonical definition.
    state?: ael.StateRef # Optional AEL State storing or journaling this datum.
    roles?: [ArchetypeRef] # Data archetypes (e.g. `domain_datum`, `aggregate_root`, `value_object`).
    traits?: [TraitRef] # Composable data traits (e.g. `has_data_class`, `has_wire_format`, `append_only`).
    patterns?: [PatternRef] # Composite data patterns (e.g. `canonical_triad`, `ddd_tactical`).
    relates?: [Relation] # Typed domain relationships (`belongs_to`, `has_many`, `governed_by`, etc.).
    overrides?: {str: {str: any}} # Per-trait overrides (e.g. custom SQL table name or DTO path).
    code?: [impl.Symbol | impl.File | impl.Label] # Optional explicit code anchors (when overriding Slot conventions).

schema Unit[slug: str](Term):
    """Single-responsibility behavioral unit inside an AEL `Component`.

    Sits cleanly between a coarse `ael.Component` (package/module) and an `ael.Operation`
    (boundary method/endpoint): represents a concrete Service, DataMapper Repository,
    Controller, Command, Handler, Projector, System, or Relay.
    """
    term_kind = "behavior"
    in_component: ael.ComponentRef # Enclosing AEL Component owning this unit's source files.
    roles: [ArchetypeRef] # Behavioral archetypes played (e.g. `core_service`, `data_mapper`, `frontend_controller`).
    traits?: [TraitRef] # Composable traits (e.g. `injectable`).
    patterns?: [PatternRef] # Patterns governing this unit (e.g. `transactional_outbox`, `idempotent_inbox`).
    relates?: [Relation] # Typed edges (`injects`, `delegates_to`, `maps`, `emits`, `validates`).
    operations?: [ael.OperationRef] # Optional core AEL Operations exposed/implemented by this unit.
    preserves?: [ael.InvariantRef] # Core AEL Invariants actively upheld by this unit.
    code?: [impl.Symbol | impl.File | impl.Label] # Live AST/file anchors resolved by AEL.
    verified_by?: [impl.Symbol | impl.File | impl.Label] # Regression tests verifying this unit's contract.

    check:
        len(roles) > 0, "onto.Unit must declare at least one Archetype in `roles`"

schema Signal[slug: str](Term):
    """Discrete command, query, domain event, UI message, or effect crossing boundaries."""
    term_kind = "signal"
    owner?: ael.ComponentRef # AEL Component defining this signal schema.
    roles: [ArchetypeRef] # Signal archetypes (e.g. `outbox_event`, `command_signal`, `query_signal`, `mvu_message`).
    payload?: DatumRef # Optional canonical Datum carried by this signal.
    traits?: [TraitRef]
    patterns?: [PatternRef]
    relates?: [Relation]
    code?: [impl.Symbol | impl.File | impl.Label]

    check:
        len(roles) > 0, "onto.Signal must declare at least one Archetype in `roles`"

schema Pattern[slug: str]:
    """Named composable bundle of `Trait`s, `Rule`s, and/or `Pipeline`s.

    Allows a Style Pack or repo to give one name to a recurring choreography
    (e.g. `layered_core`, `canonical_triad`, `hexagonal`, `transactional_outbox`).
    """
    id: str = slug
    title: str
    statement: str
    applies_to?: [TermKind]
    composes_traits?: [TraitRef]
    enforces_rules?: [RuleRef]
    enforces_pipelines?: [PipelineRef]
    pack?: str

    check:
        len(id) > 0, "Pattern id must be non-empty"
        len(title.strip()) > 0, "Pattern title must be non-empty"
        len(statement.strip()) > 0, "Pattern statement must be non-empty"
        (composes_traits and len(composes_traits) > 0) or (enforces_rules and len(enforces_rules) > 0) or (enforces_pipelines and len(enforces_pipelines) > 0), "Pattern must compose at least one trait, rule, or pipeline"
