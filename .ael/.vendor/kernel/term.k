"""Layer 0: Canonical Vocabulary (`Term`, `TermKind`, `Archetype`, `Trait`, and typed refs).

Designed as a 100% additive meta-layer directly atop AEL 0.3.0 (`import ael`):
- Extends `ael#129` (`ael.Term`) with a tiny, architecture-neutral, language-neutral
  6-value `TermKind` taxonomy so newcomers immediately know what kinds of building blocks
  exist without imposing any architectural style or English naming convention:
    - `"concept"`   — Pure domain/glossary noun with no forced code shape (default; e.g. Workspace, Pin).
    - `"container"` — Grouping, deployment, or encapsulation boundary (attaches to `ael.Component`).
    - `"data"`      — Passive data, domain model, state, or format representation (`onto.Datum` / `ael.State`).
    - `"behavior"`  — Active logic, single-responsibility unit, service, mapper, handler, or relay (`onto.Unit` / `ael.Operation`).
    - `"contract"`  — Abstract seam, port, channel, extension point, or DI interface (`ael.Interface` / `ael.Component`).
    - `"signal"`    — Discrete message, command, query, intent, effect, or domain event (`onto.Signal`).
- Every `Archetype` IS a reusable `Term` (generic building block).
- Every fine-grained domain entity (`Datum`, `Unit`, `Signal`) IS also a `Term`.
- Existing AEL 0.3.0 entities (`Component`, `Interface`, `State`, `Operation`, `Flow`, `Config`)
  are NEVER duplicated — attach `Archetype`s and `Trait`s to them via `onto.Play(ref.component(...))`.
"""
import ael

# Core 6-value architectural taxonomy for Layer 0 terms.
type TermKind = "concept" | "container" | "data" | "behavior" | "contract" | "signal"

# Reference kinds inside the additive ontology layer.
type RefKind = "term" | "archetype" | "datum" | "unit" | "signal" | "trait" | "rule" | "pipeline" | "pattern"

schema OntoRef:
    """Typed handle to an ontology declaration."""
    kind: RefKind
    id: str

    check:
        len(id) > 0, "OntoRef id must be non-empty"

schema TermRef(OntoRef):
    kind = "term"

schema ArchetypeRef(OntoRef):
    kind = "archetype"

schema DatumRef(OntoRef):
    kind = "datum"

schema UnitRef(OntoRef):
    kind = "unit"

schema SignalRef(OntoRef):
    kind = "signal"

schema TraitRef(OntoRef):
    kind = "trait"

schema RuleRef(OntoRef):
    kind = "rule"

schema PipelineRef(OntoRef):
    kind = "pipeline"

schema PatternRef(OntoRef):
    kind = "pattern"

# Reference builder helpers
term_ref = lambda slug: str -> TermRef { TermRef { id = slug } }
arch_ref = lambda slug: str -> ArchetypeRef { ArchetypeRef { id = slug } }
datum_ref = lambda slug: str -> DatumRef { DatumRef { id = slug } }
unit_ref = lambda slug: str -> UnitRef { UnitRef { id = slug } }
signal_ref = lambda slug: str -> SignalRef { SignalRef { id = slug } }
trait_ref = lambda slug: str -> TraitRef { TraitRef { id = slug } }
rule_ref = lambda slug: str -> RuleRef { RuleRef { id = slug } }
pipe_ref = lambda slug: str -> PipelineRef { PipelineRef { id = slug } }
pat_ref = lambda slug: str -> PatternRef { PatternRef { id = slug } }

schema Term[slug: str]:
    """Layer 0 canonical vocabulary entry (free of file paths; usable in any human language).

    Directly compatible with `ael#129`: `Term("workspace") { title = ..., statement = ... }`
    defaults to `term_kind = "concept"` and supports optional bounded-context `scope`
    pointing at real `ael.ComponentRef`s.
    """
    id: str = slug
    term_kind: TermKind = "concept"
    title: str # Display name in any human language (e.g. "Data Mapper", "Puerto de Entrada", "リポジトリ").
    statement: str # Concise canonical definition of what this term means in this system or pack.
    description?: str # Extra nuance, boundaries, or usage guidance.
    avoid?: [str] # Synonyms to avoid for THIS concept (not a global banned-word list).
    scope?: [ael.ComponentRef] # Optional bounded contexts where `avoid` and naming rules apply.
    locale?: str # Optional BCP-47 tag (e.g. "en", "es", "ja") for localized packs.

    check:
        len(id) > 0, "Term id must be non-empty"
        len(title.strip()) > 0, "Term title must be non-empty"
        len(statement.strip()) > 0, "Term statement must be non-empty"

schema Archetype[slug: str](Term):
    """Reusable architectural building-block `Term` defined by a Style Pack or repo extension.

    Examples: `invisible_core`, `thin_frontend`, `data_class`, `wire_format`, `disk_format`,
    `data_mapper`, `puerto_entrada`, `feature_slice`, `ecs_system`, `mvu_update`.
    """
    is_archetype: bool = True
    extends?: ArchetypeRef # Optional parent archetype (e.g. `data_mapper` extends `core_service`).
    applies_to_ael?: [ael.EntityKind] # Optional hint naming which core AEL entity kinds typically play this role.
    default_traits?: [TraitRef] # Traits automatically activated for every entity playing this archetype.
    pack?: str # Originating pack slug for provenance and pack composition.

schema Trait[slug: str]:
    """Composable capability or structural marker attached to `Archetype`s, `Play` bindings, or domain entities.

    Traits can transitively imply other traits (`implies`) or require prerequisite traits (`requires`).
    """
    id: str = slug
    title: str
    statement: str
    applies_to?: [TermKind] # Optional restriction on which `TermKind`s may carry this trait.
    implies?: [TraitRef] # Transitive traits automatically activated when this trait is present.
    requires?: [TraitRef] # Prerequisite traits that must also be present (checked statically).
    pack?: str

    check:
        len(id) > 0, "Trait id must be non-empty"
        len(title.strip()) > 0, "Trait title must be non-empty"
        len(statement.strip()) > 0, "Trait statement must be non-empty"
