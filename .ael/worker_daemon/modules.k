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
    uses = [
        ael.Use(ref.component("pkg_secret")) { purpose = "Store tokens in self-redacting secret.Secret values and scrub diagnostics with the shared Redactor." }
    ]
    forbids = [
        ael.Forbid(ref.component("worker_sandbox")) { reason = "Protocol/config leaf layer must never import sandbox/workspace internals." }
        ael.Forbid(ref.component("worker_runtime")) { reason = "Protocol/config leaf layer must never import daemon scheduling loops." }
        ael.Forbid(ref.component("worker_deliverables")) { reason = "Protocol/config leaf layer must never import deliverable adapters." }
    ]
}

ext.Module("worker_sandbox") {
    parent = ref.component("worker_daemon")
    visibility = "internal"
    title = "Sandbox, Flows & Workspace Engine"
    statement = "Provisions smolvm microVMs or gVisor k8s-sandboxes, manages outbound egress/stdio flows, sandboxmcp, and pluggable Workspaces (git://, scratch://, files://)."
    runtime = "in_process_go_package"
    implements = [ref.interface("sandbox_runtime")]
    uses = [
        ael.Use(ref.component("pkg_secret")) { purpose = "Hold sandbox tokens in self-redacting secret.Secret values and scrub error outputs." }
        ael.Use(ref.component("worker_protocol")) { purpose = "Read typed job specs, hostinfo, and secret handles." }
    ]
    forbids = [
        ael.Forbid(ref.component("worker_runtime")) { reason = "Sandbox/workspace primitives stay reusable and never import the top-level daemon loop." }
        ael.Forbid(ref.component("worker_deliverables")) { reason = "Compute-fabric sandbox/workspace layer stays cleanly separated from domain Deliverable Adapters and stewards (Invariant 5)." }
        ael.Forbid(ref.component("workclass_policy")) { reason = "Low-level sandbox/workspace runtime stays domain- and policy-agnostic; WorkClass evaluation belongs above the compute boundary (Invariant 5)." }
    ]
}

ext.Module("worker_deliverables") {
    parent = ref.component("worker_daemon")
    visibility = "internal"
    title = "Deliverable Adapters, Hatchet & Interactive Leases"
    statement = "Implements engineering, ops, content, support, interactive-lease, and steward Hatchet workflows registered by the unified worker-daemon."
    runtime = "in_process_go_package"
    preserves = [ref.invariant("cirehearsal_execution_logs_captured")]
    uses = [
        ael.Use(ref.component("pkg_httpx")) { purpose = "Enforce post-DNS SSRF filtering, redirect rejection, and TLS 1.2+ on Control Plane approval and steward HTTP calls." }
        ael.Use(ref.component("pkg_secret")) { purpose = "Store deliverable/steward credentials in secret.Secret and scrub diagnostics with the shared Redactor." }
        ael.Use(ref.component("workclass_policy")) { purpose = "Enforce canonical WorkClass gates, protected_paths, and security boundaries fail-closed." }
        ael.Use(ref.component("worker_protocol")) { purpose = "Read capability/protocol schemas and config." }
        ael.Use(ref.component("worker_sandbox")) { purpose = "Acquire, checkpoint, and release isolated sandboxes and workspaces." }
    ]
    forbids = [
        ael.Forbid(ref.component("worker_runtime")) { reason = "Deliverable adapters never import the top-level daemon loop." }
    ]
}

ext.Module("worker_runtime") {
    parent = ref.component("worker_daemon")
    visibility = "internal"
    title = "Unified Worker Daemon Runtime"
    statement = "Top-level worker-daemon binary, PSI admission controller, and Hatchet worker registration."
    runtime = "in_process_go_package"
    implements = [ref.interface("compute_fabric")]
    preserves = [ref.invariant("worker_capability_admission")]
    uses = [
        ael.Use(ref.component("pkg_secret")) { purpose = "Handle worker credentials via self-redacting secret.Secret values." }
        ael.Use(ref.component("workclass_policy")) { purpose = "Share canonical WorkClass policy types across worker runtime and deliverables." }
        ael.Use(ref.component("worker_protocol")) { purpose = "Build live capability/pack/baseline declarations." }
        ael.Use(ref.component("worker_sandbox")) { purpose = "Run jobs inside smolvm or gVisor sandboxes." }
        ael.Use(ref.component("worker_deliverables")) { purpose = "Bind Deliverable Adapters and interactive leases to Hatchet." }
    ]
}

# ============================================================================
# Bindings for worker-daemon/
# ============================================================================

impl.Bind(ref.component("worker_protocol")) {
    owns = [
        impl.glob("worker-daemon/internal/protocol/*.go"),
        impl.glob("worker-daemon/internal/fabric/*.go"),
        impl.glob("worker-daemon/internal/config/*.go"),
        impl.glob("worker-daemon/internal/hostinfo/*.go"),
        impl.glob("worker-daemon/internal/hostinfo/cgroup/*.go"),
        impl.glob("worker-daemon/internal/cp/*.go"),
    ]
}

impl.Bind(ref.component("worker_sandbox")) {
    owns = [
        impl.glob("worker-daemon/internal/machine/*.go"),
        impl.glob("worker-daemon/internal/machine/fakemachine/*.go"),
        impl.glob("worker-daemon/internal/machine/k8ssandbox/*.go"),
        impl.glob("worker-daemon/internal/workspace/*.go"),
        impl.glob("worker-daemon/internal/flows/*.go"),
        impl.glob("worker-daemon/internal/flows/flowprobe/*.go"),
        impl.glob("worker-daemon/internal/egress/*.go"),
        impl.glob("worker-daemon/internal/stdio/*.go"),
        impl.glob("worker-daemon/internal/sandboxmcp/*.go"),
    ]
}

impl.Bind(ref.component("worker_deliverables")) {
    owns = [
        impl.glob("worker-daemon/internal/deliverable/*.go"),
        impl.glob("worker-daemon/internal/deliverable/cirehearsal/*.go"),
        impl.glob("worker-daemon/internal/deliverable/content/*.go"),
        impl.glob("worker-daemon/internal/deliverable/engineering/*.go"),
        impl.glob("worker-daemon/internal/deliverable/ops/*.go"),
        impl.glob("worker-daemon/internal/deliverable/support/*.go"),
        impl.glob("worker-daemon/internal/hatchet/*.go"),
        impl.glob("worker-daemon/internal/hatchet/hatchettest/*.go"),
        impl.glob("worker-daemon/internal/hatchetprotocol/*.go"),
        impl.glob("worker-daemon/internal/hatchetprotocol/engine/dispatcher/contracts/*.go"),
        impl.glob("worker-daemon/internal/hatchetprotocol/engine/events/contracts/*.go"),
        impl.glob("worker-daemon/internal/hatchetprotocol/engine/v1/*.go"),
        impl.glob("worker-daemon/internal/hatchetprotocol/engine/workflows/contracts/*.go"),
        impl.glob("worker-daemon/internal/interactive/*.go"),
        impl.glob("worker-daemon/internal/releasesteward/*.go"),
        impl.glob("worker-daemon/internal/steward/*.go"),
    ]
}

impl.Bind(ref.component("worker_runtime")) {
    owns = [
        impl.glob("worker-daemon/Makefile"),
        impl.glob("control-plane/images/worker-daemon.Dockerfile"),
        impl.glob("worker-daemon/cmd/worker-daemon/*.go"),
        impl.glob("worker-daemon/internal/daemon/*.go"),
        impl.glob("worker-daemon/internal/daemon/testdata/*.sh"),
        impl.glob("worker-daemon/internal/fakecp/*.go"),
        impl.glob("worker-daemon/internal/latest/*.go"),
    ]
    code = [impl.symbol("Daemon::Declaration", file="worker-daemon/internal/daemon/daemon.go")]
}

# ============================================================================
# Primary R3/R4 Worker Deliverable Boundary Operations
# ============================================================================

ael.Operation(ref.component("worker_deliverables"), "verify_gate") {
    title = "Verify Engineering Deliverable Diff & WorkClass Gates"
    statement = "Evaluates sandbox diff paths and WorkClass verification/ship gates fail-closed before shipping or escalating to human review."
    calls = [
        ref.component("workclass_policy").operation("evaluate_paths"),
        ref.component("workclass_policy").operation("evaluate_gate"),
    ]
    preserves = [ref.invariant("workclass_fail_closed")]
}

impl.Bind(ref.component("worker_deliverables").operation("verify_gate")) {
    code = [impl.symbol("Adapter::VerifyGate", file="worker-daemon/internal/deliverable/engineering/adapter.go")]
    verified_by = [
        impl.symbol("TestWorkClassProtectedPathsEscalateFailClosed"),
        impl.symbol("TestWorkClassArchBoundaryRefusesUnsignedExecution"),
    ]
}

ael.Operation(ref.component("worker_deliverables"), "ship_deliverable") {
    title = "Ship Engineering Deliverable Under WorkClass Policy"
    statement = "Opens or updates pull requests and executes ship actions strictly within WorkClass gate policies without bypassing protected_paths."
    calls = [ref.component("workclass_policy").operation("evaluate_gate")]
    preserves = [ref.invariant("workclass_fail_closed")]
}

impl.Bind(ref.component("worker_deliverables").operation("ship_deliverable")) {
    code = [impl.symbol("Adapter::ShipDeliverable", file="worker-daemon/internal/deliverable/engineering/adapter.go")]
    verified_by = [impl.symbol("TestWorkClassAutonomousFeatureAutoMergeHappyPath")]
}
