"""Pack: `structure.microkernel` — Microkernel (Plug-in) Architecture.

References: Richards & Ford (Fundamentals of Software Architecture), IDE / compiler / rules-engine designs.
- Minimal Core System defines stable Extension Points and hosts a Plugin Registry.
- Independent Plugins implement Extension Points without knowing about sibling Plugins.
- Core never imports concrete Plugins; Plugins depend only on Extension Point contracts.
"""
import onto

microkernel_core = onto.Archetype("microkernel_core") {
    pack = "structure.microkernel"
    term_kind = "container"
    title = "Microkernel Core System"
    statement = "Minimal, stable runtime providing lifecycle scheduling, Extension Point contracts, and plugin discovery."
    avoid = ["monolith_core", "feature_dump"]
}

extension_point = onto.Archetype("extension_point") {
    pack = "structure.microkernel"
    term_kind = "contract"
    title = "Extension Point Contract"
    statement = "Versioned ABI/interface defined by the Microkernel Core that Plugins implement to contribute capabilities."
    avoid = ["internal_hook", "monkey_patch"]
}

plugin_registry = onto.Archetype("plugin_registry") {
    pack = "structure.microkernel"
    term_kind = "behavior"
    title = "Plugin Registry"
    statement = "Discovery and lifecycle host binding registered Plugins to Extension Points."
    avoid = ["global_singleton_map"]
}

plugin_module = onto.Archetype("plugin_module") {
    pack = "structure.microkernel"
    term_kind = "container"
    title = "Plug-in Module"
    statement = "Independently developed capability extending the Microkernel strictly through declared Extension Points."
    avoid = ["core_patch", "hardcoded_branch"]
}

core_ignorant_of_plugins = onto.Rule("microkernel_core_never_imports_plugins") {
    pack = "structure.microkernel"
    title = "Core Never Imports Concrete Plugins"
    statement = "The Microkernel Core depends only on Extension Points and the Plugin Registry, never concrete Plugin Modules."
    for_each = onto.Selector { archetypes = [onto.arch_ref("microkernel_core")] }
    forbids = [
        onto.EdgeConstraint {
            predicate = "imports"
            target = onto.Selector { archetypes = [onto.arch_ref("plugin_module")] }
            reason = "New capabilities must be added by registering a plugin, never by coupling core to concrete plugins."
        }
    ]
}

plugins_isolated = onto.Rule("microkernel_plugins_isolated") {
    pack = "structure.microkernel"
    title = "Plugins Implement Extension Points & Stay Mutually Independent"
    statement = "Plugins implement an Extension Point contract and never import sibling Plugin Modules."
    for_each = onto.Selector { archetypes = [onto.arch_ref("plugin_module")] }
    allows = [
        onto.EdgeConstraint {
            predicate = "implements"
            target = onto.Selector { archetypes = [onto.arch_ref("extension_point")] }
            reason = "Plugins attach strictly via declared Extension Points."
        }
    ]
    forbids = [
        onto.EdgeConstraint {
            predicate = "imports"
            target = onto.Selector { archetypes = [onto.arch_ref("plugin_module")], other_instance = True }
            reason = "Sibling plugins remain independently deployable and removable."
        }
    ]
}

microkernel_pattern = onto.Pattern("microkernel") {
    pack = "structure.microkernel"
    title = "Microkernel / Plug-in Architecture"
    statement = "Keeps the core minimal and stable while delivering extensible features through isolated plugins."
    enforces_rules = [
        onto.rule_ref("microkernel_core_never_imports_plugins"),
        onto.rule_ref("microkernel_plugins_isolated"),
    ]
}
