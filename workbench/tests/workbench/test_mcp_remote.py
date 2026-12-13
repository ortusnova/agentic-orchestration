"""Comprehensive unit and integration tests for the thin stdio/HTTP remote subagent
MCP server, REST API, fail-closed workclasses.json policy engine, deterministic
capability routing, Hatchet v1 + acp-broker integration, restart durability, and
OpenObserve OTLP trace correlation.
"""

from __future__ import annotations

import asyncio
import io
import json
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlparse

import httpx
import pytest
from fastapi.testclient import TestClient

from tests.workbench.conftest import make_config
from workbench.app import create_app
from workbench.cli import main as cli_main
from workbench.execution_store import ExecutionStore
from workbench.mcp_remote import (
    BACKEND_GVISOR,
    BACKEND_K8S_SANDBOX,
    BACKEND_SMOLVM,
    CallerContext,
    PathValidationError,
    RemoteMCPConfig,
    RemoteMCPServer,
    RemoteSubagentService,
    SecretRedactor,
    WorkClassCatalog,
    WorkClassPolicyError,
    canonicalize_path,
    compute_capability_routing,
    match_glob,
    parse_traceparent,
    serve_stdio_http_bridge,
)
from workbench.remote_mcp_routes import create_remote_mcp_app

OPERATOR_TOKEN = "wb-operator-secret-token-xyz987"
HATCHET_TOKEN = "hatchet-bearer-secret-token-abc123"
BROKER_TOKEN = "acp-broker-viewer-secret-tok-456"
TRANSCRIPT_TOKEN = "acp-transcript-secret-tok-789"
CP_MCP_TOKEN = "cp-spawn-secret-token-321"
OTLP_TOKEN = "openobserve-otlp-secret-tok-654"


# ---------------------------------------------------------------------------
# Fake Hatchet v1, acp-broker, control-plane MCP, and OTLP servers
# ---------------------------------------------------------------------------


class FakeHatchetServer:
    """In-memory fake Hatchet v1 REST API supporting trigger, status, and cancel."""

    def __init__(self, expected_token: str = HATCHET_TOKEN, *, single_cancel_only: bool = False):
        self.expected_token = expected_token
        self.single_cancel_only = single_cancel_only
        self.triggers: list[dict[str, Any]] = []
        self.status_calls: list[dict[str, Any]] = []
        self.cancel_calls: list[dict[str, Any]] = []
        self.runs: dict[str, dict[str, Any]] = {}
        self.fail_trigger_status: int | None = None
        self.fail_trigger_body: str = ""
        self.unreachable: bool = False
        self._seq = 0

    def transport(self) -> httpx.MockTransport:
        def handler(request: httpx.Request) -> httpx.Response:
            if self.unreachable:
                raise httpx.ConnectError("simulated hatchet outage", request=request)
            auth = request.headers.get("authorization", "")
            if self.expected_token and auth != f"Bearer {self.expected_token}":
                return httpx.Response(401, json={"error": "unauthorized"})

            path = request.url.path
            # POST /api/v1/stable/tenants/{tenant}/workflow-runs/trigger
            if request.method == "POST" and path.endswith("/workflow-runs/trigger") and "/stable/tenants/" in path:
                if self.fail_trigger_status is not None:
                    return httpx.Response(self.fail_trigger_status, text=self.fail_trigger_body)
                body = json.loads(request.content.decode("utf-8"))
                self._seq += 1
                run_id = f"hrun-{self._seq:04d}"
                record = {
                    "path": path,
                    "headers": dict(request.headers),
                    "body": body,
                    "run_id": run_id,
                }
                self.triggers.append(record)
                self.runs[run_id] = {
                    "metadata": {"id": run_id},
                    "id": run_id,
                    "status": "QUEUED",
                    "worker_host": "worker-smolvm-01"
                    if (body.get("input") or {}).get("nested")
                    else "worker-gvisor-01",
                    "session_id": f"sess-{self._seq:04d}",
                }
                return httpx.Response(200, json={"run": {"metadata": {"id": run_id}, "status": "QUEUED"}})

            # POST /api/v1/stable/tenants/{tenant}/tasks/cancel
            if request.method == "POST" and path.endswith("/tasks/cancel") and "/stable/tenants/" in path:
                if self.single_cancel_only:
                    return httpx.Response(405, json={"error": "use legacy cancel"})
                body = json.loads(request.content.decode("utf-8"))
                self.cancel_calls.append({"path": path, "headers": dict(request.headers), "body": body})
                for rid in body.get("externalIds") or []:
                    if rid in self.runs:
                        self.runs[rid]["status"] = "CANCELLED"
                return httpx.Response(200, json={"ids": body.get("externalIds") or []})

            # Legacy fallback: POST /api/v1/tenants/{tenant}/workflow-runs/cancel
            if request.method == "POST" and path.endswith("/workflow-runs/cancel"):
                body = json.loads(request.content.decode("utf-8"))
                self.cancel_calls.append({"path": path, "headers": dict(request.headers), "body": body})
                for rid in body.get("workflowRunIds") or []:
                    if rid in self.runs:
                        self.runs[rid]["status"] = "CANCELLED"
                return httpx.Response(200, json={"cancelled": True})

            # GET /api/v1/stable/workflow-runs/{run_id}
            if request.method == "GET" and "/workflow-runs/" in path:
                run_id = path.split("/workflow-runs/")[1]
                self.status_calls.append({"path": path, "headers": dict(request.headers), "run_id": run_id})
                run = self.runs.get(run_id)
                if run is None:
                    return httpx.Response(404, json={"error": "not found"})
                payload = dict(run)
                payload["run"] = {"metadata": {"id": run_id}, "status": run.get("status", "RUNNING")}
                return httpx.Response(200, json=payload)

            return httpx.Response(404, json={"error": f"unhandled {request.method} {path}"})

        return httpx.MockTransport(handler)


class FakeACPBrokerServer:
    """Fake acp-broker HTTP viewer (/events SSE or JSON) + canonical transcript store."""

    def __init__(
        self,
        expected_broker_token: str = BROKER_TOKEN,
        expected_transcript_token: str = TRANSCRIPT_TOKEN,
    ):
        self.expected_broker_token = expected_broker_token
        self.expected_transcript_token = expected_transcript_token
        self.sse_events: list[tuple[int, str, dict[str, Any]]] = []
        self.transcript_sessions: dict[str, dict[str, Any]] = {}
        self.requests: list[dict[str, Any]] = []
        self.broker_down: bool = False
        self.json_mode: bool = False

    def transport(self) -> httpx.MockTransport:
        def handler(request: httpx.Request) -> httpx.Response:
            self.requests.append(
                {
                    "method": request.method,
                    "url": str(request.url),
                    "headers": dict(request.headers),
                }
            )
            path = request.url.path
            auth = request.headers.get("authorization", "")

            if path == "/events":
                if self.broker_down:
                    raise httpx.ConnectError("broker down", request=request)
                if self.expected_broker_token and auth != f"Bearer {self.expected_broker_token}":
                    return httpx.Response(401, text="unauthorized")
                last_id = request.headers.get("last-event-id")
                qs = parse_qs(urlparse(str(request.url)).query)
                since = int(last_id) if last_id and last_id.isdigit() else None
                if since is None and "since_seq" in qs:
                    since = int(qs["since_seq"][0])
                filtered = [
                    (seq, ev, data)
                    for seq, ev, data in self.sse_events
                    if since is None or seq > since
                ]
                if self.json_mode:
                    return httpx.Response(
                        200,
                        json={"events": [{"seq": seq, "event": ev, "data": data} for seq, ev, data in filtered]},
                    )
                chunks: list[str] = [": keepalive\n\n"]
                for seq, ev, data in filtered:
                    chunks.append(f"id: {seq}\nevent: {ev}\ndata: {json.dumps(data)}\n\n")
                return httpx.Response(
                    200,
                    content="".join(chunks).encode("utf-8"),
                    headers={"Content-Type": "text/event-stream"},
                )

            # Canonical transcript store: /v1/workstreams/{ws}/sessions[/{sid}]
            if path.startswith("/v1/workstreams/"):
                if self.expected_transcript_token and auth != f"Bearer {self.expected_transcript_token}":
                    return httpx.Response(401, json={"error": "unauthorized"})
                rest = path[len("/v1/workstreams/"):]
                parts = rest.split("/")
                ws_id = parts[0]
                if len(parts) == 2 and parts[1] == "sessions":
                    sess = self.transcript_sessions.get(ws_id)
                    if not sess:
                        return httpx.Response(404, json={"error": "no sessions"})
                    return httpx.Response(200, json={"sessions": [{"session_id": sess["session_id"]}]})
                if len(parts) == 3 and parts[1] == "sessions":
                    sess = self.transcript_sessions.get(ws_id)
                    if not sess or sess["session_id"] != parts[2]:
                        return httpx.Response(404, json={"error": "session not found"})
                    return httpx.Response(200, json=sess)

            return httpx.Response(404, text="not found")

        return httpx.MockTransport(handler)


class FakeOTLPCollector:
    """Fake OpenObserve OTLP/HTTP trace collector capturing exported spans."""

    def __init__(self, expected_token: str = OTLP_TOKEN):
        self.expected_token = expected_token
        self.requests: list[dict[str, Any]] = []

    def transport(self) -> httpx.MockTransport:
        def handler(request: httpx.Request) -> httpx.Response:
            if self.expected_token and request.headers.get("authorization") != f"Bearer {self.expected_token}":
                return httpx.Response(401, json={"error": "unauthorized"})
            body = json.loads(request.content.decode("utf-8"))
            self.requests.append({"path": request.url.path, "headers": dict(request.headers), "body": body})
            return httpx.Response(200, json={"partialSuccess": {}})

        return httpx.MockTransport(handler)


class FakeControlPlaneMCP:
    """Fake control-plane /mcp/workstream spawn_workstream endpoint."""

    def __init__(self, expected_token: str = CP_MCP_TOKEN):
        self.expected_token = expected_token
        self.calls: list[dict[str, Any]] = []

    def transport(self) -> httpx.MockTransport:
        def handler(request: httpx.Request) -> httpx.Response:
            if self.expected_token and request.headers.get("authorization") != f"Bearer {self.expected_token}":
                return httpx.Response(401, json={"jsonrpc": "2.0", "id": None, "error": {"code": -32001, "message": "unauthorized"}})
            body = json.loads(request.content.decode("utf-8"))
            self.calls.append({"headers": dict(request.headers), "body": body})
            res = {
                "workstream_id": "ws-cp-001",
                "workflow_run_id": "cp-hrun-77",
                "status": "QUEUED",
            }
            return httpx.Response(
                200,
                json={
                    "jsonrpc": "2.0",
                    "id": body.get("id", 1),
                    "result": {"content": [{"type": "text", "text": json.dumps(res)}]},
                },
            )

        return httpx.MockTransport(handler)


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------


def _write_workclasses_fixture(tmp_path: Path) -> Path:
    doc = {
        "version": "v1",
        "node": "test-node",
        "protected_paths": ["infra/prod/**"],
        "workclasses": {
            "autonomous-feature": {
                "scope": {
                    "repos": ["ortusnova/agentic-orchestration", "ortusnova/homelab"],
                    "add_protected_paths": ["secrets/**", "deploy/prod/**"],
                },
                "budget": {
                    "max_usd": 10.0,
                    "max_wall_clock": "45m",
                    "max_retries": 2,
                    "max_open_prs": 3,
                    "max_spawn_depth": 2,
                    "concurrency": 2,
                },
            },
            "ops-repair": {
                "scope": {
                    "repos": ["ortusnova/agentic-orchestration"],
                },
                "budget": {
                    "max_usd": 5.0,
                    "max_wall_clock": "20m",
                    "max_retries": 2,
                    "max_open_prs": 2,
                    "max_spawn_depth": 1,
                    "concurrency": 1,
                },
            },
        },
    }
    tmp_path.mkdir(parents=True, exist_ok=True)
    path = tmp_path / "workclasses.json"
    path.write_text(json.dumps(doc, indent=2), encoding="utf-8")
    return path


def _build_service(
    tmp_path: Path,
    *,
    db_path: Path | None = None,
    workclasses_path: Path | None = None,
    hatchet: FakeHatchetServer | None = None,
    broker: FakeACPBrokerServer | None = None,
    otlp: FakeOTLPCollector | None = None,
    control_plane: FakeControlPlaneMCP | None = None,
    signed_approval_verifier=None,
    use_hatchet: bool = True,
) -> tuple[ExecutionStore, RemoteSubagentService]:
    wc_file = workclasses_path or _write_workclasses_fixture(tmp_path)
    exec_db = db_path or (tmp_path / "execution.db")
    store = ExecutionStore("", fallback_path=exec_db)
    cfg = RemoteMCPConfig(
        hatchet_url="http://hatchet.test" if use_hatchet else "",
        hatchet_tenant="tenant-prod" if use_hatchet else "",
        hatchet_token=HATCHET_TOKEN if use_hatchet else "",
        control_plane_mcp_url="http://cp-egress.test/mcp/workstream" if control_plane else "",
        control_plane_mcp_token=CP_MCP_TOKEN if control_plane else "",
        workclasses_path=str(wc_file),
        acp_broker_url="http://broker.test" if broker else "",
        acp_broker_token=BROKER_TOKEN if broker else "",
        acp_transcript_url="http://transcript.test" if broker else "",
        acp_transcript_token=TRANSCRIPT_TOKEN if broker else "",
        deploy_env="prod",
        otlp_endpoint="http://openobserve.test/api/default" if otlp else "",
        otlp_token=OTLP_TOKEN if otlp else "",
        operator_token=OPERATOR_TOKEN,
    )
    svc = RemoteSubagentService(
        execution_store=store,
        config=cfg,
        hatchet_transport=hatchet.transport() if (hatchet and use_hatchet) else None,
        broker_transport=broker.transport() if broker else None,
        control_plane_transport=control_plane.transport() if control_plane else None,
        otlp_transport=otlp.transport() if otlp else None,
        signed_approval_verifier=signed_approval_verifier,
    )
    return store, svc


def _auth_headers(token: str = OPERATOR_TOKEN, **extra: str) -> dict[str, str]:
    return {"Authorization": f"Bearer {token}", **extra}


# ---------------------------------------------------------------------------
# Unit tests: Path canonicalization, globs, workclasses.json, routing, redaction
# ---------------------------------------------------------------------------


def test_path_canonicalization_and_glob_matching():
    assert canonicalize_path("workbench/src/workbench/app.py") == "workbench/src/workbench/app.py"
    assert canonicalize_path("./src/a.py") == "src/a.py"
    assert match_glob("infra/prod/**", "infra/prod/talos/controlplane.yaml")
    assert match_glob("**/workclass*.json", "deploy/node/workclasses.json")
    assert match_glob("**/workclass*.json", "workclasses.json")
    assert match_glob(".github/workflows/**", ".github/workflows/ci.yml")
    assert not match_glob("infra/prod/**", "infra/dev/talos.yaml")

    for bad in ("", "   ", "/etc/passwd", "a/../b", "../secret", "src/trailing/", "a\\b", "C:windows\\foo", "a\x00b"):
        with pytest.raises(PathValidationError):
            canonicalize_path(bad)


def test_workclasses_overlay_fail_closed_invariants(tmp_path):
    # Attempting to remove a mandatory protected path fails closed.
    bad_remove = tmp_path / "bad_remove.json"
    bad_remove.write_text(
        json.dumps(
            {
                "version": "v1",
                "workclasses": {
                    "autonomous-feature": {
                        "scope": {"remove_protected_paths": [".github/workflows/**"]},
                    }
                },
            }
        ),
        encoding="utf-8",
    )
    with pytest.raises(WorkClassPolicyError, match="mandatory protected path"):
        WorkClassCatalog.from_file(bad_remove)

    # Invalid glob in overlay fails closed.
    bad_glob = tmp_path / "bad_glob.json"
    bad_glob.write_text(json.dumps({"version": "v1", "protected_paths": ["/abs/glob"]}), encoding="utf-8")
    with pytest.raises(WorkClassPolicyError, match="relative"):
        WorkClassCatalog.from_file(bad_glob)

    # Missing file fails closed.
    with pytest.raises(WorkClassPolicyError):
        WorkClassCatalog.from_file(tmp_path / "does-not-exist.json")


def test_capability_routing_nested_vs_lightweight():
    nested_route = compute_capability_routing(deploy_env="prod", nested=True)
    assert nested_route.runtime_class == "smolvm"
    assert nested_route.backend == BACKEND_SMOLVM
    assert nested_route.allowed_backends == (BACKEND_SMOLVM,)
    assert BACKEND_K8S_SANDBOX in nested_route.excluded_backends
    assert BACKEND_GVISOR in nested_route.excluded_backends
    assert nested_route.desired_worker_labels["backend"] == {"value": "smolvm", "required": True, "comparator": "EQUAL"}
    assert nested_route.desired_worker_labels["kvm"] == {"value": "true", "required": True, "comparator": "EQUAL"}
    assert nested_route.desired_worker_labels["nested"] == {"value": "true", "required": True, "comparator": "EQUAL"}

    kvm_route = compute_capability_routing(deploy_env="prod", requires_kvm=True)
    assert kvm_route.runtime_class == "smolvm"
    assert kvm_route.backend == BACKEND_SMOLVM
    assert BACKEND_K8S_SANDBOX in kvm_route.excluded_backends
    assert kvm_route.desired_worker_labels["kvm"]["required"] is True

    light_route = compute_capability_routing(deploy_env="prod", nested=False, requires_kvm=False)
    assert light_route.runtime_class == "gvisor_or_smolvm"
    assert light_route.preferred_backend == BACKEND_K8S_SANDBOX
    assert BACKEND_K8S_SANDBOX in light_route.allowed_backends
    assert BACKEND_GVISOR in light_route.allowed_backends
    assert BACKEND_SMOLVM in light_route.allowed_backends
    assert light_route.excluded_backends == ()
    assert light_route.desired_worker_labels["backend"]["required"] is False
    assert light_route.desired_worker_labels["backend"]["value"] == BACKEND_K8S_SANDBOX


def test_secret_redactor_scrubs_configured_and_pattern_secrets():
    redactor = SecretRedactor(HATCHET_TOKEN, BROKER_TOKEN)
    sample = {
        "msg": f"auth Bearer {HATCHET_TOKEN} and ghp_abcdefghijklmnopqrstuvwxyz123456",
        "nested": [f"api_key=sk-ant-1234567890abcdef123456", f"broker={BROKER_TOKEN}"],
    }
    scrubbed = redactor.scrub_value(sample)
    serialized = json.dumps(scrubbed)
    assert HATCHET_TOKEN not in serialized
    assert BROKER_TOKEN not in serialized
    assert "ghp_abcdefghijklmnopqrstuvwxyz123456" not in serialized
    assert "sk-ant-1234567890abcdef123456" not in serialized
    assert "[REDACTED]" in serialized


# ---------------------------------------------------------------------------
# Integration tests: HTTP MCP JSON-RPC 2.0 + REST routes + Hatchet + acp-broker
# ---------------------------------------------------------------------------


def test_http_mcp_and_rest_lifecycle_nested_and_lightweight(tmp_path, store):
    store.plan([])
    hatchet = FakeHatchetServer()
    broker = FakeACPBrokerServer()
    otlp = FakeOTLPCollector()
    broker.sse_events = [
        (1, "state", {"seq": 1, "floor": "driver", "sessionId": "sess-0001"}),
        (
            2,
            "update",
            {
                "seq": 2,
                "text": f"Running ENV=vm with Bearer {BROKER_TOKEN} and token=ghp_0123456789abcdefghijklmno",
                "time": "2026-12-11T14:10:00Z",
            },
        ),
        (3, "result", {"seq": 3, "stopReason": "end_turn", "time": "2026-12-11T14:11:00Z"}),
    ]

    exec_store, remote_svc = _build_service(tmp_path, hatchet=hatchet, broker=broker, otlp=otlp)
    cfg = make_config(store.root, operator_token=OPERATOR_TOKEN)
    app = create_app(cfg, execution_store=exec_store, remote_mcp=remote_svc)

    incoming_tp = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"

    with TestClient(app) as client:
        # 1. MCP initialize & tools/list
        r_init = client.post(
            "/mcp/remote",
            headers=_auth_headers(),
            json={"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {}},
        )
        assert r_init.status_code == 200
        assert r_init.json()["result"]["serverInfo"]["name"] == "workbench-remote-subagent"

        r_notif = client.post(
            "/mcp/remote",
            headers=_auth_headers(),
            json={"jsonrpc": "2.0", "method": "notifications/initialized"},
        )
        assert r_notif.status_code == 202

        r_list_tools = client.post(
            "/mcp/remote",
            headers=_auth_headers(),
            json={"jsonrpc": "2.0", "id": 2, "method": "tools/list"},
        )
        assert r_list_tools.status_code == 200
        tool_names = [t["name"] for t in r_list_tools.json()["result"]["tools"]]
        assert tool_names == ["dispatch_task", "task_status", "task_events", "cancel_task", "list_tasks"]

        # 2. Dispatch nested task (ENV=vm rehearsal) via MCP JSON-RPC 2.0
        r_disp_nested = client.post(
            "/mcp/remote",
            headers=_auth_headers(traceparent=incoming_tp),
            json={
                "jsonrpc": "2.0",
                "id": 3,
                "method": "tools/call",
                "params": {
                    "name": "dispatch_task",
                    "arguments": {
                        "workclass": "autonomous-feature",
                        "title": "ENV=vm rehearsal",
                        "prompt": "Run nested libvirt rehearsal",
                        "repo": "ortusnova/homelab",
                        "target_paths": ["scripts/rehearse.sh"],
                        "nested": True,
                        "estimated_usd": 3.5,
                        "correlation_id": "corr-nested-1",
                    },
                },
            },
        )
        assert r_disp_nested.status_code == 200, r_disp_nested.text
        nested_task = json.loads(r_disp_nested.json()["result"]["content"][0]["text"])
        assert nested_task["status"] == "queued"
        assert nested_task["nested"] is True
        assert nested_task["routing"]["runtime_class"] == "smolvm"
        assert nested_task["routing"]["allowed_backends"] == ["smolvm"]
        assert "k8s-sandbox" in nested_task["routing"]["excluded_backends"]
        assert nested_task["trace_id"] == "4bf92f3577b34da6a3ce929d0e0e4736"
        assert nested_task["correlation_id"] == "corr-nested-1"
        assert parse_traceparent(nested_task["traceparent"]) is not None

        # Verify Hatchet received strict smolvm labels + traceparent + workstream.id
        assert len(hatchet.triggers) == 1
        trig = hatchet.triggers[0]
        assert trig["body"]["desiredWorkerLabels"]["backend"] == {"value": "smolvm", "required": True, "comparator": "EQUAL"}
        assert trig["body"]["desiredWorkerLabels"]["nested"] == {"value": "true", "required": True, "comparator": "EQUAL"}
        assert trig["body"]["desiredWorkerLabels"]["kvm"] == {"value": "true", "required": True, "comparator": "EQUAL"}
        assert trig["body"]["additionalMetadata"]["workstream.id"] == nested_task["workstream_id"]
        assert trig["body"]["additionalMetadata"]["correlation_id"] == "corr-nested-1"
        assert trig["body"]["additionalMetadata"]["trace_id"] == "4bf92f3577b34da6a3ce929d0e0e4736"
        assert trig["headers"]["traceparent"].startswith("00-4bf92f3577b34da6a3ce929d0e0e4736-")

        # Verify OTLP span exported with exact trace_id + workstream.id + correlation_id
        assert len(otlp.requests) == 1
        otlp_span = otlp.requests[0]["body"]["resourceSpans"][0]["scopeSpans"][0]["spans"][0]
        assert otlp_span["traceId"] == "4bf92f3577b34da6a3ce929d0e0e4736"
        assert otlp_span["parentSpanId"] == "00f067aa0ba902b7"
        span_attrs = {a["key"]: a["value"] for a in otlp_span["attributes"]}
        assert span_attrs["workstream.id"] == {"stringValue": nested_task["workstream_id"]}
        assert span_attrs["correlation_id"] == {"stringValue": "corr-nested-1"}
        assert span_attrs["routing.backend"] == {"stringValue": "smolvm"}
        assert span_attrs["hatchet.workflow_run_id"] == {"stringValue": "hrun-0001"}

        # 3. Dispatch lightweight task (build/test/PR fix) via REST POST /api/v1/remote-tasks
        r_disp_light = client.post(
            "/api/v1/remote-tasks",
            headers=_auth_headers(),
            json={
                "workclass": "autonomous-feature",
                "title": "Fix workbench unit test",
                "repo": "ortusnova/agentic-orchestration",
                "target_paths": ["workbench/src/workbench/app.py"],
                "nested": False,
                "estimated_usd": 1.25,
            },
        )
        assert r_disp_light.status_code == 201, r_disp_light.text
        light_task = r_disp_light.json()
        assert light_task["nested"] is False
        assert light_task["routing"]["runtime_class"] == "gvisor_or_smolvm"
        assert light_task["routing"]["preferred_backend"] == "k8s-sandbox"
        assert "smolvm" in light_task["routing"]["allowed_backends"]
        assert "k8s-sandbox" in light_task["routing"]["allowed_backends"]
        assert r_disp_light.headers["x-workstream-id"] == light_task["workstream_id"]
        assert parse_traceparent(r_disp_light.headers["traceparent"]) is not None

        # 4. Update Hatchet run state to RUNNING and check task_status via REST and MCP
        hatchet.runs["hrun-0001"]["status"] = "RUNNING"
        r_stat = client.get(f"/api/v1/remote-tasks/{nested_task['task_id']}", headers=_auth_headers())
        assert r_stat.status_code == 200
        assert r_stat.json()["status"] == "running"
        assert r_stat.json()["worker_host"] == "worker-smolvm-01"
        assert r_stat.json()["hatchet_synced"] is True

        r_mcp_stat = client.post(
            "/mcp/remote",
            headers=_auth_headers(),
            json={
                "jsonrpc": "2.0",
                "id": 4,
                "method": "tools/call",
                "params": {"name": "task_status", "arguments": {"task_id": nested_task["task_id"]}},
            },
        )
        assert r_mcp_stat.status_code == 200
        assert json.loads(r_mcp_stat.json()["result"]["content"][0]["text"])["status"] == "running"

        # 5. Tail acp-broker events via MCP & REST (JSON + SSE) and verify secret redaction
        r_ev = client.post(
            "/mcp/remote",
            headers=_auth_headers(),
            json={
                "jsonrpc": "2.0",
                "id": 5,
                "method": "tools/call",
                "params": {
                    "name": "task_events",
                    "arguments": {"task_id": nested_task["task_id"], "since_seq": 1, "limit": 10},
                },
            },
        )
        assert r_ev.status_code == 200
        ev_doc = json.loads(r_ev.json()["result"]["content"][0]["text"])
        assert ev_doc["source"] == "acp-broker"
        assert [e["seq"] for e in ev_doc["events"]] == [2, 3]
        assert ev_doc["next_cursor"] == "3"
        raw_ev_text = r_ev.text
        assert BROKER_TOKEN not in raw_ev_text
        assert "ghp_0123456789abcdefghijklmno" not in raw_ev_text
        assert "[REDACTED]" in raw_ev_text

        # Live SSE streaming endpoint also redacts secrets
        r_sse = client.get(
            f"/api/v1/remote-tasks/{nested_task['task_id']}/events",
            params={"stream": "true"},
            headers=_auth_headers(),
        )
        assert r_sse.status_code == 200
        assert "text/event-stream" in r_sse.headers["content-type"]
        assert BROKER_TOKEN not in r_sse.text
        assert "ghp_0123456789abcdefghijklmno" not in r_sse.text
        assert "[REDACTED]" in r_sse.text

        # 6. List tasks via REST & MCP with filters
        r_list = client.get("/api/v1/remote-tasks", params={"nested": "true"}, headers=_auth_headers())
        assert r_list.status_code == 200
        assert r_list.json()["total"] == 1
        assert r_list.json()["tasks"][0]["task_id"] == nested_task["task_id"]

        r_mcp_list = client.post(
            "/mcp/remote",
            headers=_auth_headers(),
            json={
                "jsonrpc": "2.0",
                "id": 6,
                "method": "tools/call",
                "params": {"name": "list_tasks", "arguments": {"workclass": "autonomous-feature"}},
            },
        )
        assert r_mcp_list.status_code == 200
        assert json.loads(r_mcp_list.json()["result"]["content"][0]["text"])["total"] == 2

        # 7. Cancel task via REST & verify Hatchet cancel + persisted cancelled state
        r_cancel = client.post(
            f"/api/v1/remote-tasks/{nested_task['task_id']}/cancel",
            headers=_auth_headers(),
            json={"reason": "superseded by new rehearsal"},
        )
        assert r_cancel.status_code == 200
        assert r_cancel.json()["status"] == "cancelled"
        assert r_cancel.json()["hatchet_cancelled"] is True
        assert len(hatchet.cancel_calls) == 1
        assert hatchet.runs["hrun-0001"]["status"] == "CANCELLED"

        # Cancel second task via MCP cancel_task
        r_mcp_cancel = client.post(
            "/mcp/remote",
            headers=_auth_headers(),
            json={
                "jsonrpc": "2.0",
                "id": 7,
                "method": "tools/call",
                "params": {
                    "name": "cancel_task",
                    "arguments": {"task_id": light_task["task_id"], "reason": "done early"},
                },
            },
        )
        assert r_mcp_cancel.status_code == 200
        assert json.loads(r_mcp_cancel.json()["result"]["content"][0]["text"])["status"] == "cancelled"
        assert len(hatchet.cancel_calls) == 2

        # Ensure no upstream tokens leaked in any response
        for resp in (r_init, r_disp_nested, r_disp_light, r_stat, r_ev, r_sse, r_list, r_cancel, r_mcp_cancel):
            blob = resp.text + "".join(f"{k}:{v}" for k, v in resp.headers.items())
            for secret in (OPERATOR_TOKEN, HATCHET_TOKEN, BROKER_TOKEN, OTLP_TOKEN):
                assert secret not in blob


def test_fail_closed_auth_and_policy_denials_never_call_hatchet(tmp_path, store):
    store.plan([])
    hatchet = FakeHatchetServer()
    exec_store, remote_svc = _build_service(tmp_path, hatchet=hatchet)
    cfg = make_config(store.root, operator_token=OPERATOR_TOKEN)
    app = create_app(cfg, execution_store=exec_store, remote_mcp=remote_svc)

    with TestClient(app) as client:
        # 1. Missing or invalid auth -> 401 fail-closed on MCP and all REST endpoints
        assert client.post("/mcp/remote", json={"jsonrpc": "2.0", "id": 1, "method": "tools/list"}).status_code == 401
        r_unauth = client.post(
            "/mcp/remote",
            headers={"Authorization": "Bearer wrong-token"},
            json={"jsonrpc": "2.0", "id": 1, "method": "tools/list"},
        )
        assert r_unauth.status_code == 401
        assert "WWW-Authenticate" in r_unauth.headers
        assert client.get("/api/v1/remote-tasks").status_code == 401
        assert client.post("/api/v1/remote-tasks", json={"workclass": "autonomous-feature", "title": "x"}).status_code == 401
        assert client.get("/api/v1/remote-tasks/rtask-1").status_code == 401
        assert client.get("/api/v1/remote-tasks/rtask-1/events").status_code == 401
        assert client.post("/api/v1/remote-tasks/rtask-1/cancel").status_code == 401

        # 2. Protected paths glob match (overlay & mandatory) -> 403
        for protected_path in (
            "infra/prod/talos/controlplane.yaml",
            "secrets/vault.enc",
            ".github/workflows/release.yml",
            "deploy/workclasses.json",
            "control-plane/internal/workclass/schema.go",
            "pkg/nono/config.yaml",
        ):
            r = client.post(
                "/api/v1/remote-tasks",
                headers=_auth_headers(),
                json={
                    "workclass": "autonomous-feature",
                    "title": "Edit protected file",
                    "repo": "ortusnova/agentic-orchestration",
                    "target_paths": [protected_path],
                },
            )
            assert r.status_code == 403, f"{protected_path}: {r.text}"
            assert r.json()["error"]["code"] == "protected_path_violation"

        # 3. Path traversal & absolute paths -> 403 (via MCP too!)
        for bad_path, expected_code in (
            ("../etc/shadow", "path_traversal"),
            ("src/../../.github/workflows/ci.yml", "path_traversal"),
            ("/etc/passwd", "malformed_path"),
            ("C:\\Windows\\system32", "malformed_path"),
        ):
            r_mcp = client.post(
                "/mcp/remote",
                headers=_auth_headers(),
                json={
                    "jsonrpc": "2.0",
                    "id": 10,
                    "method": "tools/call",
                    "params": {
                        "name": "dispatch_task",
                        "arguments": {
                            "workclass": "autonomous-feature",
                            "title": "Bad path",
                            "repo": "ortusnova/agentic-orchestration",
                            "target_paths": [bad_path],
                        },
                    },
                },
            )
            assert r_mcp.status_code == 403, f"{bad_path}: {r_mcp.text}"
            assert r_mcp.json()["error"]["data"]["code"] == expected_code

        # 4. Out-of-scope repository (and empty repo when scope.repos is restricted) -> 403
        for bad_repo in ("evil/repo", ""):
            r_repo = client.post(
                "/api/v1/remote-tasks",
                headers=_auth_headers(),
                json={
                    "workclass": "autonomous-feature",
                    "title": "Out of scope repo",
                    "repo": bad_repo,
                },
            )
            assert r_repo.status_code == 403
            assert r_repo.json()["error"]["code"] == "repo_out_of_scope"

        # 5. Unapproved arch-boundary (even when caller tries to spoof signed_approval=True!) -> 403
        r_arch = client.post(
            "/api/v1/remote-tasks",
            headers=_auth_headers(),
            json={
                "workclass": "arch-boundary",
                "title": "Modify security boundary",
                "signed_approval": True,
                "target_paths": ["control-plane/internal/workclass/schema.go"],
            },
        )
        assert r_arch.status_code == 403
        assert r_arch.json()["error"]["code"] == "signed_approval_required"

        # 6. Budget bounds exceeded (USD, wall clock, spawn depth, retries) -> 403
        r_usd = client.post(
            "/api/v1/remote-tasks",
            headers=_auth_headers(),
            json={
                "workclass": "autonomous-feature",
                "title": "Too expensive",
                "repo": "ortusnova/agentic-orchestration",
                "estimated_usd": 25.0,
            },
        )
        assert r_usd.status_code == 403 and r_usd.json()["error"]["code"] == "budget_usd_exceeded"

        r_wall = client.post(
            "/api/v1/remote-tasks",
            headers=_auth_headers(),
            json={
                "workclass": "autonomous-feature",
                "title": "Too slow",
                "repo": "ortusnova/agentic-orchestration",
                "max_wall_clock_seconds": 7200,
            },
        )
        assert r_wall.status_code == 403 and r_wall.json()["error"]["code"] == "wall_clock_exceeded"

        r_depth = client.post(
            "/api/v1/remote-tasks",
            headers=_auth_headers(),
            json={
                "workclass": "autonomous-feature",
                "title": "Too deep",
                "repo": "ortusnova/agentic-orchestration",
                "spawn_depth": 5,
            },
        )
        assert r_depth.status_code == 403 and r_depth.json()["error"]["code"] == "spawn_depth_exceeded"

        # 7. Incompatible capability routing (nested=True pinned to k8s-sandbox) -> 403
        r_cap = client.post(
            "/api/v1/remote-tasks",
            headers=_auth_headers(),
            json={
                "workclass": "autonomous-feature",
                "title": "Nested on gVisor",
                "repo": "ortusnova/agentic-orchestration",
                "nested": True,
                "backend": "k8s-sandbox",
            },
        )
        assert r_cap.status_code == 403 and r_cap.json()["error"]["code"] == "incompatible_capability_routing"

        # 8. Unknown workclass -> 403
        r_unk = client.post(
            "/api/v1/remote-tasks",
            headers=_auth_headers(),
            json={"workclass": "nonexistent-wc", "title": "Nope"},
        )
        assert r_unk.status_code == 403 and r_unk.json()["error"]["code"] == "unknown_workclass"

        # ZERO Hatchet runs were ever dispatched across all denials!
        assert hatchet.triggers == []


def test_concurrency_limit_and_verified_arch_boundary_approval(tmp_path, store):
    store.plan([])
    hatchet = FakeHatchetServer()

    def verify_signed(args: dict[str, Any], _caller: CallerContext) -> bool:
        return args.get("approval_commit_sig") == "valid-gpg-sig-01"

    exec_store, remote_svc = _build_service(
        tmp_path,
        hatchet=hatchet,
        signed_approval_verifier=verify_signed,
    )
    cfg = make_config(store.root, operator_token=OPERATOR_TOKEN)
    app = create_app(cfg, execution_store=exec_store, remote_mcp=remote_svc)

    with TestClient(app) as client:
        # ops-repair has concurrency=1 in fixture: first succeeds, second is refused fail-closed.
        r1 = client.post(
            "/api/v1/remote-tasks",
            headers=_auth_headers(),
            json={
                "workclass": "ops-repair",
                "title": "Repair #1",
                "repo": "ortusnova/agentic-orchestration",
            },
        )
        assert r1.status_code == 201
        r2 = client.post(
            "/api/v1/remote-tasks",
            headers=_auth_headers(),
            json={
                "workclass": "ops-repair",
                "title": "Repair #2",
                "repo": "ortusnova/agentic-orchestration",
            },
        )
        assert r2.status_code == 403
        assert r2.json()["error"]["code"] == "concurrency_limit_exceeded"
        assert len(hatchet.triggers) == 1

        # arch-boundary succeeds ONLY with server-verified signed approval
        r_arch_ok = client.post(
            "/api/v1/remote-tasks",
            headers=_auth_headers(),
            json={
                "workclass": "arch-boundary",
                "title": "Signed boundary update",
                "approval_commit_sig": "valid-gpg-sig-01",
                "target_paths": ["control-plane/internal/workclass/schema.go"],
            },
        )
        assert r_arch_ok.status_code == 201
        assert len(hatchet.triggers) == 2


def test_durability_across_workbench_restarts(tmp_path, store):
    """Tasks dispatched before restart survive in execution_store and continue tracking Hatchet."""
    store.plan([])
    db_path = tmp_path / "durable_execution.db"
    wc_path = _write_workclasses_fixture(tmp_path)
    hatchet = FakeHatchetServer(single_cancel_only=True)
    broker = FakeACPBrokerServer()
    broker.broker_down = True  # simulate live broker exited -> fallback to canonical transcript store

    # --- Process lifecycle #1: dispatch task, then shut down completely ---
    store1, svc1 = _build_service(tmp_path, db_path=db_path, workclasses_path=wc_path, hatchet=hatchet, broker=broker)
    app1 = create_app(make_config(store.root, operator_token=OPERATOR_TOKEN), execution_store=store1, remote_mcp=svc1)
    with TestClient(app1) as client1:
        r = client1.post(
            "/api/v1/remote-tasks",
            headers=_auth_headers(traceparent="00-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-bbbbbbbbbbbbbbbb-01"),
            json={
                "workclass": "autonomous-feature",
                "title": "Survive laptop sleep and workbench restart",
                "repo": "ortusnova/agentic-orchestration",
                "nested": True,
                "correlation_id": "corr-durable-42",
            },
        )
        assert r.status_code == 201
        dispatched = r.json()
        task_id = dispatched["task_id"]
        run_id = dispatched["workflow_run_id"]

    # While workbench is down, Hatchet advances the run and canonical transcript is stored.
    hatchet.runs[run_id]["status"] = "RUNNING"
    hatchet.runs[run_id]["session_id"] = "sess-durable-1"
    broker.transcript_sessions[task_id] = {
        "session_id": "sess-durable-1",
        "events": [
            {"seq": 1, "event": "prompt", "text": f"Start run with {TRANSCRIPT_TOKEN}"},
            {"seq": 2, "event": "agent", "text": "Rehearsal VM booted cleanly"},
        ],
    }

    # --- Process lifecycle #2: brand new ExecutionStore + RemoteSubagentService + FastAPI app ---
    store2, svc2 = _build_service(tmp_path, db_path=db_path, workclasses_path=wc_path, hatchet=hatchet, broker=broker)
    app2 = create_app(make_config(store.root, operator_token=OPERATOR_TOKEN), execution_store=store2, remote_mcp=svc2)
    with TestClient(app2) as client2:
        listed = client2.get("/api/v1/remote-tasks", headers=_auth_headers())
        assert listed.status_code == 200
        assert listed.json()["total"] == 1
        assert listed.json()["tasks"][0]["task_id"] == task_id

        status_resp = client2.get(f"/api/v1/remote-tasks/{task_id}", headers=_auth_headers())
        assert status_resp.status_code == 200
        st = status_resp.json()
        assert st["status"] == "running"
        assert st["workflow_run_id"] == run_id
        assert st["trace_id"] == "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
        assert st["correlation_id"] == "corr-durable-42"
        assert st["routing"]["runtime_class"] == "smolvm"

        # Canonical transcript store tailing with secret redaction
        ev_resp = client2.get(f"/api/v1/remote-tasks/{task_id}/events", headers=_auth_headers())
        assert ev_resp.status_code == 200
        ev_doc = ev_resp.json()
        assert ev_doc["source"] == "transcript-store"
        assert len(ev_doc["events"]) == 2
        assert TRANSCRIPT_TOKEN not in ev_resp.text
        assert "[REDACTED]" in ev_resp.text

        # Cancel works via single-run cancel fallback when batch cancel returns 405
        c_resp = client2.post(f"/api/v1/remote-tasks/{task_id}/cancel", headers=_auth_headers())
        assert c_resp.status_code == 200
        assert c_resp.json()["status"] == "cancelled"
        assert hatchet.runs[run_id]["status"] == "CANCELLED"


def test_hatchet_error_scrubs_secrets_and_control_plane_spawn_backend(tmp_path, store):
    store.plan([])
    # 1. Upstream Hatchet 500 echoing token must NEVER leak token to caller
    hatchet = FakeHatchetServer()
    hatchet.fail_trigger_status = 500
    hatchet.fail_trigger_body = f"internal error while checking Bearer {HATCHET_TOKEN}"
    exec_store, svc = _build_service(tmp_path, hatchet=hatchet)
    app = create_app(make_config(store.root, operator_token=OPERATOR_TOKEN), execution_store=exec_store, remote_mcp=svc)
    with TestClient(app) as client:
        r = client.post(
            "/api/v1/remote-tasks",
            headers=_auth_headers(),
            json={
                "workclass": "autonomous-feature",
                "title": "Trigger hatchet 500",
                "repo": "ortusnova/agentic-orchestration",
            },
        )
        assert r.status_code == 502
        assert HATCHET_TOKEN not in r.text
        assert "[REDACTED]" in r.text

    # 2. Optional control-plane spawn_workstream backend
    cp = FakeControlPlaneMCP()
    exec_store2, svc2 = _build_service(tmp_path / "cp", control_plane=cp, use_hatchet=False)
    app2 = create_app(make_config(store.root, operator_token=OPERATOR_TOKEN), execution_store=exec_store2, remote_mcp=svc2)
    with TestClient(app2) as client2:
        r_cp = client2.post(
            "/api/v1/remote-tasks",
            headers=_auth_headers(),
            json={
                "workclass": "autonomous-feature",
                "title": "Dispatch via control-plane spawn_workstream",
                "repo": "ortusnova/agentic-orchestration",
                "nested": False,
            },
        )
        assert r_cp.status_code == 201
        doc = r_cp.json()
        assert doc["dispatch_backend"] == "control_plane_mcp"
        assert doc["workflow_run_id"] == "cp-hrun-77"
        assert len(cp.calls) == 1
        assert cp.calls[0]["body"]["params"]["name"] == "spawn_workstream"
        assert CP_MCP_TOKEN not in r_cp.text


def test_stdio_mcp_direct_and_http_bridge(tmp_path):
    hatchet = FakeHatchetServer()
    broker = FakeACPBrokerServer()
    broker.json_mode = True
    broker.sse_events = [
        (1, "update", {"seq": 1, "text": f"stdout with {BROKER_TOKEN}"}),
    ]
    exec_store, svc = _build_service(tmp_path, hatchet=hatchet, broker=broker)
    server = RemoteMCPServer(svc, require_stdio_auth=True, stdio_auth_token=OPERATOR_TOKEN)

    async def run_direct_stdio() -> list[dict[str, Any]]:
        try:
            requests = [
                {"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {}},
                {"jsonrpc": "2.0", "method": "notifications/initialized"},
                {"jsonrpc": "2.0", "id": 2, "method": "tools/list"},  # missing auth -> 401
                {
                    "jsonrpc": "2.0",
                    "id": 3,
                    "method": "tools/call",
                    "params": {
                        "name": "dispatch_task",
                        "arguments": {
                            "workclass": "autonomous-feature",
                            "title": "Stdio dispatched nested task",
                            "repo": "ortusnova/homelab",
                            "nested": True,
                        },
                        "_meta": {"authorization": f"Bearer {OPERATOR_TOKEN}"},
                    },
                },
                {
                    "jsonrpc": "2.0",
                    "id": 4,
                    "method": "tools/call",
                    "params": {
                        "name": "list_tasks",
                        "arguments": {},
                        "_meta": {"authorization": f"Bearer {OPERATOR_TOKEN}"},
                    },
                },
            ]
            stdin = io.StringIO("\n".join(json.dumps(r) for r in requests) + "\n")
            stdout = io.StringIO()
            rc = await server.serve_stdio(stdin=stdin, stdout=stdout)
            assert rc == 0
            return [json.loads(line) for line in stdout.getvalue().splitlines() if line.strip()]
        finally:
            await svc.aclose()
            exec_store.close()

    responses = asyncio.run(run_direct_stdio())
    # Notification produces no output -> 4 responses for 4 request IDs
    assert [r["id"] for r in responses] == [1, 2, 3, 4]
    assert responses[0]["result"]["protocolVersion"] == "2025-06-18"
    assert responses[1]["error"]["data"]["http_status"] == 401
    dispatched = json.loads(responses[2]["result"]["content"][0]["text"])
    assert dispatched["routing"]["runtime_class"] == "smolvm"
    assert "k8s-sandbox" in dispatched["routing"]["excluded_backends"]
    listed = json.loads(responses[3]["result"]["content"][0]["text"])
    assert listed["total"] == 1

    # Thin stdio-to-HTTP bridge forwarding to create_remote_mcp_app
    hatchet2 = FakeHatchetServer()
    store2, svc2 = _build_service(tmp_path / "bridge", hatchet=hatchet2)
    standalone_app = create_remote_mcp_app(svc2, operator_token=OPERATOR_TOKEN)

    async def run_bridge() -> list[dict[str, Any]]:
        transport = httpx.ASGITransport(app=standalone_app)
        try:
            stdin = io.StringIO(
                json.dumps({"jsonrpc": "2.0", "id": 10, "method": "tools/list"}) + "\n"
                + json.dumps(
                    {
                        "jsonrpc": "2.0",
                        "id": 11,
                        "method": "tools/call",
                        "params": {
                            "name": "dispatch_task",
                            "arguments": {
                                "workclass": "autonomous-feature",
                                "title": "Bridge lightweight task",
                                "repo": "ortusnova/agentic-orchestration",
                                "nested": False,
                            },
                        },
                    }
                )
                + "\n"
            )
            stdout = io.StringIO()
            rc = await serve_stdio_http_bridge(
                workbench_url="http://workbench.test",
                token=OPERATOR_TOKEN,
                stdin=stdin,
                stdout=stdout,
                transport=transport,
            )
            assert rc == 0
            return [json.loads(line) for line in stdout.getvalue().splitlines() if line.strip()]
        finally:
            await svc2.aclose()
            store2.close()

    bridge_resps = asyncio.run(run_bridge())
    assert len(bridge_resps) == 2
    assert len(bridge_resps[0]["result"]["tools"]) == 5
    bridge_task = json.loads(bridge_resps[1]["result"]["content"][0]["text"])
    assert bridge_task["routing"]["runtime_class"] == "gvisor_or_smolvm"
    assert OPERATOR_TOKEN not in json.dumps(bridge_resps)


def test_cli_mcp_serve_validation_and_http_startup(tmp_path, monkeypatch, capsys):
    import uvicorn

    wc_path = _write_workclasses_fixture(tmp_path)
    # Missing workclasses file -> exit code 2 fail-closed
    rc_bad = cli_main(["mcp-serve", "--transport", "stdio", "--workclasses", str(tmp_path / "missing.json")])
    assert rc_bad == 2
    assert "cannot read workclasses file" in capsys.readouterr().err

    # --transport http without token -> exit code 2 fail-closed
    monkeypatch.delenv("WORKBENCH_OPERATOR_TOKEN", raising=False)
    monkeypatch.delenv("WORKBENCH_OPERATOR_TOKEN_FILE", raising=False)
    rc_no_tok = cli_main(["mcp-serve", "--transport", "http", "--workclasses", str(wc_path), "--home", str(tmp_path)])
    assert rc_no_tok == 2
    assert "WORKBENCH_OPERATOR_TOKEN" in capsys.readouterr().err

    # --transport http with token invokes uvicorn cleanly
    started: list[tuple[str, int]] = []
    monkeypatch.setattr(uvicorn, "run", lambda app, host, port, **kw: started.append((host, port)))
    rc_ok = cli_main(
        [
            "mcp-serve",
            "--transport",
            "http",
            "--host",
            "127.0.0.1",
            "--port",
            "8799",
            "--workclasses",
            str(wc_path),
            "--home",
            str(tmp_path),
            "--token",
            OPERATOR_TOKEN,
        ]
    )
    assert rc_ok == 0
    assert started == [("127.0.0.1", 8799)]


def test_mcp_protocol_edge_cases_role_denial_and_offline_hatchet_status(tmp_path, store):
    store.plan([])
    hatchet = FakeHatchetServer()
    exec_store, svc = _build_service(tmp_path, hatchet=hatchet)
    cfg = make_config(
        store.root,
        password_hash="",
        auth_mode="proxy",
        proxy_auth_user_header="X-authentik-username",
        proxy_auth_groups_header="X-authentik-groups",
        proxy_auth_planner_group="eng",
        proxy_auth_approver_group="approvers",
        operator_token=OPERATOR_TOKEN,
    )
    app = create_app(cfg, execution_store=exec_store, remote_mcp=svc)

    with TestClient(app) as client:
        # Authenticated proxy user without planner role gets 403 fail-closed on MCP and REST
        no_role_hdrs = {"X-authentik-username": "bob", "X-authentik-groups": "sales"}
        r_role_mcp = client.post(
            "/mcp/remote",
            headers=no_role_hdrs,
            json={"jsonrpc": "2.0", "id": 1, "method": "tools/list"},
        )
        assert r_role_mcp.status_code == 403
        assert r_role_mcp.json()["error"]["code"] == -32003
        assert client.get("/api/v1/remote-tasks", headers=no_role_hdrs).status_code == 403

        # GET /mcp/remote -> 401 without auth, 405 with auth
        assert client.get("/mcp/remote").status_code == 401
        r_get = client.get("/mcp/remote", headers=_auth_headers())
        assert r_get.status_code == 405
        assert r_get.headers["allow"] == "POST"

        # JSON-RPC parse error, batch rejection, ping, unknown method, unknown tool
        r_parse = client.post("/mcp/remote", headers=_auth_headers(), content=b"{bad json")
        assert r_parse.status_code == 200 and r_parse.json()["error"]["code"] == -32700

        r_batch = client.post("/mcp/remote", headers=_auth_headers(), json=[{"jsonrpc": "2.0", "id": 1, "method": "ping"}])
        assert r_batch.status_code == 200 and r_batch.json()["error"]["code"] == -32600

        r_ping = client.post("/mcp/remote", headers=_auth_headers(), json={"jsonrpc": "2.0", "id": 2, "method": "ping"})
        assert r_ping.status_code == 200 and r_ping.json()["result"] == {}

        r_unknown = client.post("/mcp/remote", headers=_auth_headers(), json={"jsonrpc": "2.0", "id": 3, "method": "nope/method"})
        assert r_unknown.status_code == 200 and r_unknown.json()["error"]["code"] == -32601

        r_bad_tool = client.post(
            "/mcp/remote",
            headers=_auth_headers(),
            json={"jsonrpc": "2.0", "id": 4, "method": "tools/call", "params": {"name": "no_such_tool", "arguments": {}}},
        )
        assert r_bad_tool.status_code == 400 and r_bad_tool.json()["error"]["code"] == -32602

        # Dispatch one task, then take Hatchet offline -> task_status degrades cleanly using durable execution_store
        r_ok = client.post(
            "/api/v1/remote-tasks",
            headers=_auth_headers(),
            json={
                "workclass": "autonomous-feature",
                "title": "Offline status resilience",
                "repo": "ortusnova/agentic-orchestration",
            },
        )
        assert r_ok.status_code == 201
        task_id = r_ok.json()["task_id"]

        hatchet.unreachable = True
        r_offline = client.get(f"/api/v1/remote-tasks/{task_id}", headers=_auth_headers())
        assert r_offline.status_code == 200
        st = r_offline.json()
        assert st["task_id"] == task_id
        assert st["status"] == "queued"
        assert st["hatchet_synced"] is False
        assert "hatchet_sync_error" in st
        assert HATCHET_TOKEN not in r_offline.text


def test_corrupt_workclasses_catalog_fails_closed(tmp_path):
    bad_wc = tmp_path / "corrupt_workclasses.json"
    bad_wc.write_text("{not valid json", encoding="utf-8")
    hatchet = FakeHatchetServer()
    store, svc = _build_service(tmp_path, workclasses_path=bad_wc, hatchet=hatchet)
    app = create_remote_mcp_app(svc, operator_token=OPERATOR_TOKEN)

    with TestClient(app) as client:
        r = client.post(
            "/api/v1/remote-tasks",
            headers=_auth_headers(),
            json={"workclass": "autonomous-feature", "title": "Should fail closed"},
        )
        assert r.status_code == 403
        assert r.json()["error"]["code"] == "policy_unavailable"
        assert hatchet.triggers == []


def test_workclasses_hard_invariants_and_non_arch_protected_path_denial(tmp_path):
    # Weakening arch-boundary gates must fail closed on overlay load.
    weak_arch = tmp_path / "weak_arch.json"
    weak_arch.write_text(
        json.dumps({"version": "v1", "workclasses": {"arch-boundary": {"gates": {"pre_execute": "auto"}}}}),
        encoding="utf-8",
    )
    with pytest.raises(WorkClassPolicyError, match="hard invariant"):
        WorkClassCatalog.from_file(weak_arch)

    # Explicit protected_paths dropping mandatory paths must fail closed on overlay load.
    dropped_prot = tmp_path / "dropped_prot.json"
    dropped_prot.write_text(
        json.dumps({"version": "v1", "workclasses": {"autonomous-feature": {"scope": {"protected_paths": ["docs/**"]}}}}),
        encoding="utf-8",
    )
    with pytest.raises(WorkClassPolicyError, match="mandatory protected_paths"):
        WorkClassCatalog.from_file(dropped_prot)

    # Malformed budget type must raise WorkClassPolicyError and fail closed on service init.
    bad_budget = tmp_path / "bad_budget.json"
    bad_budget.write_text(
        json.dumps({"version": "v1", "workclasses": {"autonomous-feature": {"budget": {"max_usd": "not-a-number"}}}}),
        encoding="utf-8",
    )
    hatchet = FakeHatchetServer()
    store_bad, svc_bad = _build_service(tmp_path / "bad_budget_run", workclasses_path=bad_budget, hatchet=hatchet)
    with TestClient(create_remote_mcp_app(svc_bad, operator_token=OPERATOR_TOKEN)) as client_bad:
        r_bad = client_bad.post(
            "/api/v1/remote-tasks",
            headers=_auth_headers(),
            json={"workclass": "autonomous-feature", "title": "Bad budget catalog"},
        )
        assert r_bad.status_code == 403
        assert r_bad.json()["error"]["code"] == "policy_unavailable"

    # Even when signed_approval_verifier returns True, non-arch-boundary workclasses MUST NOT touch protected_paths.
    store_ok, svc_ok = _build_service(
        tmp_path / "strict_arch",
        hatchet=hatchet,
        signed_approval_verifier=lambda _args, _caller: True,
    )
    with TestClient(create_remote_mcp_app(svc_ok, operator_token=OPERATOR_TOKEN)) as client:
        r_deny = client.post(
            "/api/v1/remote-tasks",
            headers=_auth_headers(),
            json={
                "workclass": "autonomous-feature",
                "title": "Try touching protected path under non-arch workclass",
                "repo": "ortusnova/agentic-orchestration",
                "target_paths": [".github/workflows/ci.yml"],
            },
        )
        assert r_deny.status_code == 403
        assert r_deny.json()["error"]["code"] == "protected_path_violation"
        assert hatchet.triggers == []


def test_kind_preservation_terminal_cancel_validation_broker_isolation_and_sse_fallback(tmp_path):
    hatchet = FakeHatchetServer()
    broker = FakeACPBrokerServer()
    store, svc = _build_service(tmp_path, hatchet=hatchet, broker=broker)
    app = create_remote_mcp_app(svc, operator_token=OPERATOR_TOKEN)

    with TestClient(app) as client:
        # Strict validation rejects string booleans, non-int min_cpu, and credential-bearing broker_url.
        r_bool = client.post(
            "/api/v1/remote-tasks",
            headers=_auth_headers(),
            json={
                "workclass": "autonomous-feature",
                "title": "Bad bool",
                "repo": "ortusnova/agentic-orchestration",
                "nested": "false",
            },
        )
        assert r_bool.status_code == 400 and r_bool.json()["error"]["code"] == "invalid_request"

        r_cpu = client.post(
            "/api/v1/remote-tasks",
            headers=_auth_headers(),
            json={
                "workclass": "autonomous-feature",
                "title": "Bad cpu",
                "repo": "ortusnova/agentic-orchestration",
                "min_cpu": "lots",
            },
        )
        assert r_cpu.status_code == 400 and r_cpu.json()["error"]["code"] == "invalid_request"

        r_cred = client.post(
            "/api/v1/remote-tasks",
            headers=_auth_headers(),
            json={
                "workclass": "autonomous-feature",
                "title": "Cred url",
                "repo": "ortusnova/agentic-orchestration",
                "broker_url": "http://user:pass@evil.test",
            },
        )
        assert r_cred.status_code == 400 and r_cred.json()["error"]["code"] == "invalid_broker_url"

        # Non-engineering workclass (ops-triage -> kind="ops") preserves kind across status sync and cancel.
        r_ops = client.post(
            "/api/v1/remote-tasks",
            headers=_auth_headers(),
            json={"workclass": "ops-triage", "title": "Investigate alert"},
        )
        assert r_ops.status_code == 201
        ops_id = r_ops.json()["task_id"]
        ops_run = r_ops.json()["workflow_run_id"]
        assert store.get_workstream(ops_id)["kind"] == "ops"

        hatchet.runs[ops_run]["status"] = "RUNNING"
        assert client.get(f"/api/v1/remote-tasks/{ops_id}", headers=_auth_headers()).status_code == 200
        assert store.get_workstream(ops_id)["kind"] == "ops"

        # Cancel once -> cancelled, kind preserved; cancel again -> idempotent without extra Hatchet call.
        r_c1 = client.post(f"/api/v1/remote-tasks/{ops_id}/cancel", headers=_auth_headers(), json={"reason": "done"})
        assert r_c1.status_code == 200 and r_c1.json()["hatchet_cancelled"] is True
        assert store.get_workstream(ops_id)["kind"] == "ops"
        r_c2 = client.post(f"/api/v1/remote-tasks/{ops_id}/cancel", headers=_auth_headers(), json={"reason": "again"})
        assert r_c2.status_code == 200 and r_c2.json()["hatchet_cancelled"] is False
        assert len(hatchet.cancel_calls) == 1

        # Completed task cannot be overwritten to cancelled (returns 409).
        r_done = client.post(
            "/api/v1/remote-tasks",
            headers=_auth_headers(),
            json={"workclass": "ops-triage", "title": "Complete cleanly"},
        )
        done_id = r_done.json()["task_id"]
        done_run = r_done.json()["workflow_run_id"]
        hatchet.runs[done_run]["status"] = "COMPLETED"
        hatchet.runs[done_run]["session_id"] = "sess-fallback-1"
        assert client.get(f"/api/v1/remote-tasks/{done_id}", headers=_auth_headers()).json()["status"] == "completed"
        r_cancel_done = client.post(f"/api/v1/remote-tasks/{done_id}/cancel", headers=_auth_headers())
        assert r_cancel_done.status_code == 409
        assert r_cancel_done.json()["error"]["code"] == "task_already_terminal"
        assert store.get_workstream(done_id)["status"] == "completed"

        # Untrusted caller-supplied broker_url must NEVER receive server's acp_broker_token.
        broker.requests.clear()
        r_untrusted = client.post(
            "/api/v1/remote-tasks",
            headers=_auth_headers(),
            json={
                "workclass": "ops-triage",
                "title": "Caller custom broker origin",
                "broker_url": "http://untrusted-broker.test",
            },
        )
        assert r_untrusted.status_code == 201
        untrusted_id = r_untrusted.json()["task_id"]
        client.get(f"/api/v1/remote-tasks/{untrusted_id}/events", headers=_auth_headers())
        broker_reqs = [req for req in broker.requests if req["url"].startswith("http://untrusted-broker.test")]
        assert len(broker_reqs) == 1
        assert "authorization" not in broker_reqs[0]["headers"]

        # SSE stream falls back cleanly to canonical transcript store when live broker is down.
        broker.broker_down = True
        broker.transcript_sessions[done_id] = {
            "session_id": "sess-fallback-1",
            "events": [{"seq": 1, "event": "agent", "data": {"text": f"fallback {TRANSCRIPT_TOKEN}"}}],
        }
        r_sse_fb = client.get(
            f"/api/v1/remote-tasks/{done_id}/events",
            params={"stream": "true"},
            headers=_auth_headers(),
        )
        assert r_sse_fb.status_code == 200
        assert "text/event-stream" in r_sse_fb.headers["content-type"]
        assert "fallback" in r_sse_fb.text
        assert TRANSCRIPT_TOKEN not in r_sse_fb.text
        assert "[REDACTED]" in r_sse_fb.text


