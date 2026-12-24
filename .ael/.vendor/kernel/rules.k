"""Layer 1: Universal Structural & Coupling Rules (`Rule`, `Selector`, and the 7 Code Predicates).

Rules express quantified architectural laws over `Archetype`s and `Trait`s — applying uniformly
to both core AEL entities tagged via `onto.Play` (Components, Interfaces, States, Operations)
and fine-grained domain entities (`Datum`, `Unit`, `Signal`).

Rules can link directly to core AEL Reasoning & Intent (`per = [ref.decision(...), ref.invariant(...)]`).

7 Universal Code Predicates:
  1. `exists`      — file, symbol, or asset matching a slot exists (already in `ael-ast`)
  2. `imports`     — static module/package/symbol import or type reference (already in `ael-ast`)
  3. `naming`      — identifier/path template or `avoid` stem check (already in `ael-ast`)
  4. `annotations` — language metadata: Go struct tags, Python/TS/Java decorators, Rust `#[derive]`
  5. `implements`  — implements an interface/protocol/trait (or `accepts` via DI parameter/field)
  6. `constructs`  — instantiates a concrete type (`new Foo()`, `Foo{}`, `Foo()`)
  7. `calls`       — static call / method invocation
"""
import ael

type PredicateKind = "exists" | "imports" | "constructs" | "implements" | "accepts" | "calls" | "annotations" | "naming"

type Severity = "error" | "warn"

type GoverningRef = ael.ConstraintRef | ael.InvariantRef | ael.DecisionRef

schema Selector:
    """Picks the set of `Archetype`s, `Trait`s, or `TermKind`s a rule applies to or targets."""
    archetypes?: [ArchetypeRef]
    traits?: [TraitRef]
    term_kinds?: [TermKind]
    other_instance?: bool # True means "a DIFFERENT instance of the matched archetype" (e.g. slice A != slice B).
    same_owner?: bool # True means "scoped to the same owning Datum/Component" (e.g. Story's DiskFormat -> Story's DataMapper).
    in_container_archetype?: ArchetypeRef # Restrict match to entities inside a Component playing this archetype.

    check:
        (archetypes and len(archetypes) > 0) or (traits and len(traits) > 0) or (term_kinds and len(term_kinds) > 0), "Selector must specify at least one archetype, trait, or term_kind"

schema CompanionRequirement:
    """Requires a paired/companion artifact for every matched entity (e.g. `disk_format` => `data_mapper`)."""
    role: ArchetypeRef
    relation?: str # Expected relationship verb (e.g. "maps_between", "validates", "compensates").
    in_container?: ArchetypeRef # Optional container archetype where the companion must reside.
    cardinality?: Cardinality = "1"
    note?: str

schema EdgeConstraint:
    """Allows or forbids a directed code-level edge (`imports`, `constructs`, `calls`, `accepts`, `implements`)."""
    predicate: PredicateKind
    target: Selector
    reason: str
    per?: [GoverningRef] # Optional core AEL Decision/Invariant/Constraint governing this rule.
    patterns?: [str] # Optional annotation or method patterns (e.g. forbid `db:` tags or `Update*`/`Delete*`).

    check:
        len(reason.strip()) > 0, "EdgeConstraint reason must be non-empty"

schema RouteConstraint:
    """Requires interactions toward `destination` to pass through `via` (blocks shortcuts and enforces DRY)."""
    destination: Selector
    via: [ArchetypeRef]
    predicate: PredicateKind = "calls"
    reason: str
    per?: [GoverningRef]

    check:
        len(via) > 0, "RouteConstraint must declare at least one `via` archetype"
        len(reason.strip()) > 0, "RouteConstraint reason must be non-empty"

schema ExclusiveCapability:
    """Restricts a predicate (`constructs`, `calls`, `imports`) targeting matched entities to `only_in` roles."""
    predicate: PredicateKind
    only_in: [ArchetypeRef]
    reason: str
    per?: [GoverningRef]

    check:
        len(only_in) > 0, "ExclusiveCapability must declare at least one allowed role in `only_in`"
        len(reason.strip()) > 0, "ExclusiveCapability reason must be non-empty"

schema Rule[slug: str]:
    """Declarative architectural law enforced across matching `Archetype`s / `Trait`s."""
    id: str = slug
    title: str
    statement: str
    severity: Severity = "error"
    per?: [GoverningRef] # Core AEL Decision, Invariant, or Constraint motivating this rule.
    for_each: Selector # Universal quantifier: applies to every entity/code-unit matching this selector.
    requires?: [CompanionRequirement] # Companions/facets that MUST exist for each matched item.
    allows?: [EdgeConstraint] # Explicitly permitted edges (allowlist semantics when paired with `closed = True`).
    forbids?: [EdgeConstraint] # Prohibited imports, calls, constructions, annotations, or methods.
    must_route_through?: [RouteConstraint] # Anti-shortcut / DRY delegation rules.
    exclusive?: [ExclusiveCapability] # Capability isolation (e.g. only CompositionRoot may `constructs`; only Relay may `calls` Broker).
    acyclic?: bool # When True, the `imports`/`calls` graph among matched instances must be a DAG (no cycles).
    closed?: bool # When True, edges of the constrained predicate not listed in `allows` are forbidden.
    pack?: str

    check:
        len(id) > 0, "Rule id must be non-empty"
        len(title.strip()) > 0, "Rule title must be non-empty"
        len(statement.strip()) > 0, "Rule statement must be non-empty"
        (requires and len(requires) > 0) or (allows and len(allows) > 0) or (forbids and len(forbids) > 0) or (must_route_through and len(must_route_through) > 0) or (exclusive and len(exclusive) > 0) or acyclic, "Rule must declare at least one constraint clause"
