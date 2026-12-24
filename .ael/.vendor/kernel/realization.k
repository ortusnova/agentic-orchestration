"""Layer 2: Template-Driven Code Realization, Naming Conventions & Directory Layouts.

Extends core AEL's `impl.Bind` (which anchors individual files/symbols one-by-one) with
three composable Layer 2 primitives scoped to real `ael.ComponentRef`s:

1. `NamingPolicy` — Connects Layer 0 `Term.id` & `Term.avoid` to deterministic identifier
   and filename checks (auto-deriving PascalCase / snake_case / camelCase / kebab-case stems
   inside each Term's bounded-context `scope`, with explicit `allow_stems` / `forbid_stems`).
2. `Slot`         — Maps an `Archetype` (and optional `Trait`s) to a path template, required
   AST exports, companion files (tests, migrations, DTOs), vocabulary strictness
   (`"exact" | "compound" | "open"`), and AST/annotation/import constraints.
3. `Layout`       — Refines an `ael.Component`'s `impl.Bind.owns` file tree with declared
   `Slot`s, `strict_tree` enforcement, `forbid_paths` (blocking `utils/` / `helpers/` dumping
   grounds), and `public_entrypoints`. Reusable directory-organization templates are declared
   as `LayoutPattern`s in `packs/layout/`.
"""
import ael

type Stack = "go" | "python" | "rust" | "typescript" | "java" | "csharp" | "generic"

# Controls how `{datum}` / `{term}` placeholders in a `Slot` match declared vocabulary.
type VocabularyMode = "exact" | "compound" | "open"

# Code surfaces checked by `NamingPolicy` against `Term.avoid` and `forbid_stems`.
type NamingTarget = "filename" | "dir" | "type_decl" | "func_decl" | "method_decl"

schema NamingPolicy[slug: str]:
    """Deterministic code-naming policy bridging Layer 0 `Term.avoid` to AST/file identifiers."""
    id: str = slug
    stack: Stack = "generic"
    title?: str
    statement?: str
    derive_from_avoid: bool = True # Auto-normalize `Term.avoid` phrases into Pascal/snake/camel/kebab stems within `Term.scope`.
    check_targets: [NamingTarget] = ["filename", "type_decl", "func_decl"]
    scope?: [ael.ComponentRef] # Optional subset of components (omit for repo-wide).
    allow_stems?: [str] # Explicit false-positive exemptions (e.g. `["HttpClient"]`).
    forbid_stems?: [str] # Extra banned stems beyond `Term.avoid` (e.g. `["Util", "Helper", "Misc"]`).
    case_rules?: {str: str} # Optional convention map (e.g. `{ filename = "snake_case", type_decl = "PascalCase" }`).
    pack?: str

    check:
        len(id) > 0, "NamingPolicy id must be non-empty"
        len(check_targets) > 0, "NamingPolicy must check at least one NamingTarget"

schema Slot:
    """Filesystem + AST + companion + vocabulary matching template for realizing an `Archetype`."""
    id?: str # Optional slot name surfaced in `layout/slot-mismatch` diagnostics.
    archetypes?: [ArchetypeRef] # Archetypes hosted by files matching this slot.
    path_template?: str # e.g. `"control-plane/internal/api/http/{datum:snake_plural}.go"`
    symbol_templates?: [str] # Internal or exported symbol templates (e.g. `["Store::*{datum:pascal}*"]`).
    exports?: [str] # Required exported AST symbols (e.g. `["{datum:pascal}DTO", "To{datum:pascal}DTO"]`).
    vocabulary: VocabularyMode = "open" # `"exact"` (declared Term/Datum slug), `"compound"` (contains stem), or `"open"`.
    companions?: [str] # Required paired files for every match (e.g. colocated/mirrored tests, SQL migrations).
    asset_globs?: [str] # Non-AST companion assets (e.g. `"migrations/postgres/*.sql"`).
    require_annotations?: [str] # Required tags/decorators/derives (e.g. `"@dataclass"`, `"#[derive(Serialize)]"`).
    forbid_annotations?: [str] # Prohibited tags/decorators/derives (e.g. `"db:"`, `"@Entity"`, `"sqlalchemy"`).
    forbid_methods?: [str] # Prohibited method name globs (e.g. `"Update*"`, `"Delete*"` for append-only).
    forbid_imports?: [str] # Prohibited external package globs (e.g. `"database/sql"`, `"net/http"`, `"sqlalchemy"`).
    companion_test_template?: str # Convenience shorthand for a single paired test file template.

    check:
        path_template or (symbol_templates and len(symbol_templates) > 0) or (exports and len(exports) > 0) or (asset_globs and len(asset_globs) > 0) or (require_annotations and len(require_annotations) > 0) or (forbid_annotations and len(forbid_annotations) > 0) or (forbid_imports and len(forbid_imports) > 0), "Slot must specify at least one matching or constraint field"

schema Realization[slug: str]:
    """Binds a single abstract `Archetype` (optionally scoped by `Trait` or `ael.ComponentRef`) to stack-specific code checks."""
    id: str = slug
    stack: Stack
    target_archetype: ArchetypeRef
    when_traits?: [TraitRef]
    in_component?: ael.ComponentRef # Core AEL Component whose `impl.Bind.owns` territory this Slot refines.
    slot: Slot
    statement?: str

    check:
        len(id) > 0, "Realization id must be non-empty"

schema Layout[ref: ael.ComponentRef]:
    """Component-scoped directory & naming blueprint refining `impl.Bind.owns` (from `ael#129`).

    Enforces `strict_tree` (every owned file matches a declared `Slot`), blocks catch-all
    dumping grounds (`forbid_paths`), pins `public_entrypoints`, and links to a `NamingPolicy`
    and/or reusable `LayoutPattern`.
    """
    component: ael.ComponentRef = ref
    id: str = "${ref.id}::layout"
    follows?: str # Optional `LayoutPattern` slug this component layout instantiates.
    naming_policy?: str # Optional `NamingPolicy` slug governing identifiers in this component.
    slots?: [Slot] # Typed file/export/companion slots inside this component's `impl.Bind.owns` territory.
    strict_tree: bool = False # When True, every file owned by `component` must match at least one declared `Slot`.
    forbid_paths?: [str] # Repo- or component-relative path globs banned deterministically (e.g. `"**/utils/**"`).
    public_entrypoints?: [str] # Files allowed to be imported from outside this component/module.

    check:
        (slots and len(slots) > 0) or (forbid_paths and len(forbid_paths) > 0) or (public_entrypoints and len(public_entrypoints) > 0) or follows, "Layout must declare slots, forbid_paths, public_entrypoints, or follows"
        (slots and len(slots) > 0) if strict_tree, "Layout with strict_tree = True must declare at least one Slot"

schema LayoutPattern[slug: str]:
    """Reusable directory & naming organization pattern shipped in `packs/layout/` (Axis 6).

    Orthogonal to architectural style packs: a team can pair `structure.layered_core` with
    either `layout.package_by_layer` or `layout.modular_tree`, and either `test_colocated`
    or `test_mirror`.
    """
    id: str = slug
    title: str
    statement: str
    slots?: [Slot]
    strict_tree: bool = False
    forbid_paths?: [str]
    public_entrypoint_templates?: [str]
    naming_policy?: NamingPolicy
    pack?: str

    check:
        len(id) > 0, "LayoutPattern id must be non-empty"
        len(title.strip()) > 0, "LayoutPattern title must be non-empty"
        len(statement.strip()) > 0, "LayoutPattern statement must be non-empty"
