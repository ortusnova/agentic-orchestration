import ael
import ael.ref
import ael.impl
import ext

# ============================================================================
# Worker-Daemon Internal Modules (Mapped to Current worker-daemon/ Packages)
# ============================================================================

ext.Module("worker_protocol") {
    parent = ref.component("worker_daemon")
    title = "Worker Protocol & Config Leaf"
    statement = "Pure wire schema, config, hostinfo/PSI probes, and secret helpers shared by worker runtime and adapters."
    runtime = "in_process_go_package"
    forbids = [
        ael.Forbid(ref.component("worker_runtime")) { reason = "Protocol/config leaf layer must never import daemon scheduling loops." }
        ael.Forbid(ref.component("worker_deliverables")) { reason = "Protocol/config leaf layer must never import deliverable adapters." }
        ael.Forbid(ref.component("worker_steward_legacy")) { reason = "Protocol/config leaf layer must never import steward-worker entrypoint." }
    ]
}

ext.Module("worker_sandbox") {
    parent = ref.component("worker_daemon")
    visibility = "internal"
    title = "Sandbox, Flows & Workspace Engine"
    statement = "Provisions smolvm microVMs or gVisor k8s-sandboxes, manages outbound egress/stdio flows, sandboxmcp, and pluggable Workspaces (git://, scratch://, files://)."
    runtime = "in_process_go_package"
    uses = [
        ael.Use(ref.component("worker_protocol")) { purpose = "Read typed job specs, hostinfo, and secret handles." }
    ]
    forbids = [
        ael.Forbid(ref.component("worker_runtime")) { reason = "Sandbox/workspace primitives stay reusable and never import the top-level daemon loop." }
        ael.Forbid(ref.component("worker_steward_legacy")) { reason = "Sandbox engine never depends on steward-worker." }
    ]
}

ext.Module("worker_deliverables") {
    parent = ref.component("worker_daemon")
    visibility = "internal"
    title = "Deliverable Adapters, Hatchet & Interactive Leases"
    statement = "Implements engineering, ops, content, support, interactive-lease, and steward Hatchet workflows registered by the unified worker-daemon."
    runtime = "in_process_go_package"
    uses = [
        ael.Use(ref.component("workclass_policy")) { purpose = "Enforce canonical WorkClass gates, protected_paths, and security boundaries fail-closed." }
        ael.Use(ref.component("worker_protocol")) { purpose = "Read capability/protocol schemas and config." }
        ael.Use(ref.component("worker_sandbox")) { purpose = "Acquire, checkpoint, and release isolated sandboxes and workspaces." }
    ]
    forbids = [
        ael.Forbid(ref.component("worker_runtime")) { reason = "Deliverable adapters never import the top-level daemon loop." }
        ael.Forbid(ref.component("worker_steward_legacy")) { reason = "Deliverable adapters never import the deprecated cmd/steward-worker binary." }
    ]
}

ext.Module("worker_runtime") {
    parent = ref.component("worker_daemon")
    visibility = "internal"
    title = "Unified Worker Daemon Runtime"
    statement = "Top-level worker-daemon binary, PSI admission controller, Hatchet registration, and transitional Sortie polling loop (retiring Sortie in Step B)."
    runtime = "in_process_go_package"
    preserves = [ref.invariant("worker_capability_admission")]
    uses = [
        ael.Use(ref.component("workclass_policy")) { purpose = "Share canonical WorkClass policy types across worker runtime and deliverables." }
        ael.Use(ref.component("worker_protocol")) { purpose = "Build live capability/pack/baseline declarations." }
        ael.Use(ref.component("worker_sandbox")) { purpose = "Run jobs inside smolvm or gVisor sandboxes." }
        ael.Use(ref.component("worker_deliverables")) { purpose = "Bind Deliverable Adapters and interactive leases to Hatchet." }
    ]
    forbids = [
        ael.Forbid(ref.component("worker_steward_legacy")) { reason = "Unified worker-daemon folds stewards in directly, never imports legacy cmd/steward-worker." }
    ]
}

ext.Module("worker_steward_legacy") {
    parent = ref.component("worker_daemon")
    visibility = "internal"
    title = "Legacy cmd/steward-worker Binary (Deprecated — Fold in Step B)"
    statement = "Separate steward-worker binary carved out during an overnight batch; deprecated and scheduled to fold into unified worker-daemon in Step B."
    runtime = "deprecated_go_binary"
    uses = [
        ael.Use(ref.component("worker_deliverables")) { purpose = "Runs steward Hatchet workflows until folded into cmd/worker-daemon." }
    ]
}

# ============================================================================
# Bindings for worker-daemon/
# ============================================================================

impl.Bind(ref.component("worker_protocol")) {
    owns = [
        impl.glob("worker-daemon/internal/protocol/**"),
        impl.glob("worker-daemon/internal/config/**"),
        impl.glob("worker-daemon/internal/hostinfo/**"),
        impl.glob("worker-daemon/internal/secret/**"),
        impl.glob("worker-daemon/internal/cp/**"),
    ]
}

impl.Bind(ref.component("worker_sandbox")) {
    owns = [
        impl.glob("worker-daemon/internal/machine/**"),
        impl.glob("worker-daemon/internal/workspace/**"),
        impl.glob("worker-daemon/internal/flows/**"),
        impl.glob("worker-daemon/internal/egress/**"),
        impl.glob("worker-daemon/internal/stdio/**"),
        impl.glob("worker-daemon/internal/sandboxmcp/**"),
    ]
}

impl.Bind(ref.component("worker_deliverables")) {
    owns = [
        impl.glob("worker-daemon/internal/deliverable/**"),
        impl.glob("worker-daemon/internal/hatchet/**"),
        impl.glob("worker-daemon/internal/hatchetprotocol/**"),
        impl.glob("worker-daemon/internal/interactive/**"),
        impl.glob("worker-daemon/internal/releasesteward/**"),
        impl.glob("worker-daemon/internal/steward/**"),
    ]
}

impl.Bind(ref.component("worker_runtime")) {
    owns = [
        impl.glob("worker-daemon/cmd/worker-daemon/**"),
        impl.glob("worker-daemon/internal/daemon/**"),
        impl.glob("worker-daemon/internal/fakecp/**"),
    ]
    code = [impl.symbol("Daemon::Declaration", file="worker-daemon/internal/daemon/daemon.go")]
}

impl.Bind(ref.component("worker_steward_legacy")) {
    owns = [impl.glob("worker-daemon/cmd/steward-worker/**")]
}
