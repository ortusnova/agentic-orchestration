"""Pack: `layout.anti_sprawl` — Zero-Ceremony Anti-Sprawl Hygiene & Avoid-Stem Naming.

Starter organizational mixin any repository can adopt on day one without restructuring
directories:
- Deterministically blocks catch-all agent dumping grounds (`utils/`, `helpers/`, `misc/`, `common/`).
- Enables automatic `Term.avoid` -> forbidden code-stem normalization across filenames,
  types, and functions within each Term's `scope`.
"""
import onto

anti_sprawl_naming = onto.NamingPolicy("anti_sprawl_naming") {
    pack = "layout.anti_sprawl"
    title = "Anti-Sprawl Avoid-Term & Generic-Stem Naming Policy"
    statement = "Auto-derives forbidden code stems from Term.avoid and blocks generic dumping-ground type names."
    derive_from_avoid = True
    check_targets = ["filename", "dir", "type_decl", "func_decl"]
    forbid_stems = ["Misc", "Helper", "Util", "Utils", "CommonStuff"]
}

anti_sprawl_layout = onto.LayoutPattern("anti_sprawl") {
    pack = "layout.anti_sprawl"
    title = "Anti-Sprawl Directory & Naming Hygiene"
    statement = "Blocks catch-all dumping-ground directories and enforces canonical vocabulary stems."
    forbid_paths = [
        "**/utils/**",
        "**/helpers/**",
        "**/misc/**",
        "**/common/**",
        "**/shared_utils/**",
    ]
    naming_policy = anti_sprawl_naming
}
