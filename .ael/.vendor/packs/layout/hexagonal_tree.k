"""Pack: `layout.hexagonal_tree` — Hexagonal (Ports & Adapters) Directory Organization.

Pairs naturally with `structure.hexagonal` and `wiring.di_boundaries`:
- Mirrors the Hexagon on disk: `core/domain/`, `core/ports/`, `adapters/in/`, `adapters/out/`,
  and `bootstrap/` (exclusive Composition Root).
"""
import onto

hexagonal_tree = onto.LayoutPattern("hexagonal_tree") {
    pack = "layout.hexagonal_tree"
    title = "Hexagonal Directory Tree (core / ports / adapters / bootstrap)"
    statement = "Maps domain core, driving/driven ports, inbound/outbound adapters, and composition root to explicit folders."
    strict_tree = True
    forbid_paths = ["**/utils/**", "**/helpers/**", "**/core/**/adapters/**"]
    slots = [
        onto.Slot {
            id = "hex_domain_slot"
            archetypes = [onto.arch_ref("hexagon_core")]
            path_template = "{root}/core/domain/{datum:snake}.{ext}"
            vocabulary = "exact"
        }
        onto.Slot {
            id = "hex_driving_port_slot"
            archetypes = [onto.arch_ref("driving_port")]
            path_template = "{root}/core/ports/in/{name:snake}.{ext}"
            vocabulary = "compound"
        }
        onto.Slot {
            id = "hex_driven_port_slot"
            archetypes = [onto.arch_ref("driven_port")]
            path_template = "{root}/core/ports/out/{name:snake}.{ext}"
            vocabulary = "compound"
        }
        onto.Slot {
            id = "hex_driving_adapter_slot"
            archetypes = [onto.arch_ref("driving_adapter")]
            path_template = "{root}/adapters/in/{transport}/{name:snake}.{ext}"
            vocabulary = "compound"
        }
        onto.Slot {
            id = "hex_driven_adapter_slot"
            archetypes = [onto.arch_ref("driven_adapter")]
            path_template = "{root}/adapters/out/{tech}/{name:snake}.{ext}"
            vocabulary = "compound"
        }
        onto.Slot {
            id = "hex_bootstrap_slot"
            archetypes = [onto.arch_ref("composition_root")]
            path_template = "{root}/bootstrap/{name:snake}.{ext}"
            vocabulary = "open"
        }
    ]
}
