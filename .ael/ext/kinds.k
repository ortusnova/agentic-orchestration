import ael

type Placement = "control_plane" | "worker_host" | "in_sandbox" | "build_tool" | "optional_edge" | "transitional"

schema Deployable[slug: str](ael.Component):
    id = slug
    subtype = "deployable"
    placement: Placement
    binary?: str
    roles?: [str]
    check:
        parent is Undefined or parent is None, "Deployable must be a top-level component (no parent)"
        not external, "Deployable represents an in-repo runnable artifact"

schema Library[slug: str](ael.Component):
    id = slug
    subtype = "library"
    check:
        parent is Undefined or parent is None, "Library must be a top-level component (no parent)"
        not external, "Library represents an in-repo shared library"

schema Module[slug: str](ael.Component):
    id = slug
    subtype = "module"
    parent: ael.ComponentRef
    check:
        not external, "Module represents an internal package inside a Deployable or Library"
