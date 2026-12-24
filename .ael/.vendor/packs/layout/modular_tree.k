"""Pack: `layout.modular_tree` — Modular Monolith Directory Tree (Public Facade + Private `internal/`).

Pairs naturally with `structure.modular_monolith` and `data.ddd_tactical`:
- Top-level partitioning by Business Module (`modules/{module:snake}/`).
- Every module exposes a single public facade (`api.{ext}` / `events.{ext}`).
- All implementation details live under `modules/{module:snake}/internal/**`, reinforcing
  encapsulation mechanically on disk (matches ArchUnit / dependency-cruiser / Go `internal/`).
"""
import onto

modular_tree = onto.LayoutPattern("modular_tree") {
    pack = "layout.modular_tree"
    title = "Modular Monolith Tree (Public API + Private internal/)"
    statement = "Partitions top-level folders by business module with explicit public API files and private internal/ subtrees."
    strict_tree = True
    forbid_paths = ["**/utils/**", "**/helpers/**", "**/shared_internals/**"]
    public_entrypoint_templates = [
        "{root}/modules/{module:snake}/api.{ext}",
        "{root}/modules/{module:snake}/events.{ext}",
    ]
    slots = [
        onto.Slot {
            id = "module_public_api"
            archetypes = [onto.arch_ref("module_api")]
            path_template = "{root}/modules/{module:snake}/api.{ext}"
            vocabulary = "exact"
        }
        onto.Slot {
            id = "module_internal_domain"
            archetypes = [onto.arch_ref("module_internal"), onto.arch_ref("data_class")]
            path_template = "{root}/modules/{module:snake}/internal/domain/{datum:snake}.{ext}"
            exports = ["{datum:pascal}"]
            vocabulary = "exact"
        }
        onto.Slot {
            id = "module_internal_impl"
            archetypes = [onto.arch_ref("module_internal")]
            path_template = "{root}/modules/{module:snake}/internal/{layer}/{name:snake}.{ext}"
            vocabulary = "open"
        }
    ]
}
