"""Pack: `layout.package_by_layer` — Horizontal Technical-Layer Directory Organization.

Pairs naturally with `structure.layered_core`, `structure.clean_onion`, and `data.data_triad`:
- Groups files horizontally by architectural role (`domain/`, `store/`, `services/`, `http/`).
- Restricts domain data slots to declared `onto.Datum` vocabulary (`vocabulary = "exact"`).
- Enforces `strict_tree = True` and forbids catch-all dumping grounds.
"""
import onto

package_by_layer = onto.LayoutPattern("package_by_layer") {
    pack = "layout.package_by_layer"
    title = "Package by Layer (Horizontal Archetype Folders)"
    statement = "Organizes files by technical role (domain, store, services, transport) with strict slot matching and anti-sprawl rules."
    strict_tree = True
    forbid_paths = ["**/utils/**", "**/helpers/**", "**/misc/**", "**/common/**"]
    slots = [
        onto.Slot {
            id = "domain_data_slot"
            archetypes = [onto.arch_ref("data_class")]
            path_template = "{root}/domain/{datum:snake}.{ext}"
            exports = ["{datum:pascal}"]
            vocabulary = "exact"
        }
        onto.Slot {
            id = "data_mapper_slot"
            archetypes = [onto.arch_ref("data_mapper"), onto.arch_ref("disk_format")]
            path_template = "{root}/store/{datum:snake}_repo.{ext}"
            exports = ["{datum:pascal}Repository"]
            vocabulary = "exact"
        }
        onto.Slot {
            id = "core_service_slot"
            archetypes = [onto.arch_ref("core_service")]
            path_template = "{root}/services/{unit:snake}.{ext}"
            exports = ["{unit:pascal}"]
            vocabulary = "compound"
        }
        onto.Slot {
            id = "transport_controller_slot"
            archetypes = [onto.arch_ref("frontend_controller"), onto.arch_ref("wire_format")]
            path_template = "{root}/http/{datum:snake_plural}.{ext}"
            exports = ["{datum:pascal}DTO"]
            vocabulary = "exact"
        }
    ]
}
