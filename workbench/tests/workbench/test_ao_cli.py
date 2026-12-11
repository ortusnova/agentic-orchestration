from __future__ import annotations

import io
import json
import tomllib
from pathlib import Path
from typing import Any

import httpx
import pytest
from fastapi.testclient import TestClient

from tests.workbench.conftest import make_config, settle, sign_in
from tests.workbench.fake_sortie import FakeSortie
from tests.workbench.test_approvals import billing
from tests.workbench.test_watch import validate_offline
from tests.workbench.test_workers import FakeBrokers, running, update
from workbench.ao_cli import (
    EXIT_AUTH,
    EXIT_ERROR,
    EXIT_INTERRUPTED,
    EXIT_OK,
    EXIT_USAGE,
    main,
    run_async,
)
from workbench.app import create_app
from workbench.config import Config, ConfigError
from workbench.escalations import (
    EscalationEmitter,
    NtfyBackend,
    PreparedPost,
    PushoverBackend,
    WebhookBackend,
    build_backend,
    register_backend,
)

BASE_URL = "https://cp.example.test"
API_TOKEN = "ao-secret-token-xyz"


def _invoke(
    argv: list[str],
    *,
    transport: httpx.AsyncBaseTransport | None = None,
    env: dict[str, str] | None = None,
    stdin: io.StringIO | None = None,
) -> tuple[int, str, str]:
    out, err = io.StringIO(), io.StringIO()
    base_env = {"AO_CONTROL_PLANE_URL": BASE_URL, "AO_API_TOKEN": API_TOKEN} if env is None else env
    code = main(argv, env=base_env, transport=transport, stdin=stdin, stdout=out, stderr=err)
    return code, out.getvalue(), err.getvalue()


class FakeControlPlane:
    """Offline fake control-plane HTTP server backed by ``httpx.MockTransport``."""

    def __init__(self, *, required_token: str = API_TOKEN, required_cookie: str = ""):
        self.required_token = required_token
        self.required_cookie = required_cookie
        self.requests: list[tuple[str, str, dict[str, str], Any]] = []
        self.goals: dict[str, dict[str, Any]] = {}
        self.inbox: list[dict[str, Any]] = []
        self.gate_responses: dict[str, tuple[int, dict[str, Any]]] = {}
        self.stream_payloads: dict[str, str] = {}
        self.stream_raises: dict[str, BaseException] = {}
        self.commands: list[tuple[str, dict[str, Any]]] = []
        self.forced_status: int | None = None
        self.forced_body: dict[str, Any] = {}
        self.connect_error: Exception | None = None
        self._goal_seq = 0

    def transport(self) -> httpx.MockTransport:
        return httpx.MockTransport(self._handle)

    def _check_auth(self, request: httpx.Request) -> httpx.Response | None:
        if self.forced_status is not None:
            return httpx.Response(self.forced_status, json=self.forced_body)
        if self.required_cookie:
            cookie = request.headers.get("cookie", "")
            if f"workbench_session={self.required_cookie}" not in cookie:
                return httpx.Response(401, json={"error": {"code": "unauthorized", "message": "missing session cookie"}})
            return None
        if self.required_token:
            if request.headers.get("authorization") != f"Bearer {self.required_token}":
                return httpx.Response(401, json={"error": {"code": "unauthorized", "message": "invalid bearer token"}})
        return None

    def _handle(self, request: httpx.Request) -> httpx.Response:
        if self.connect_error is not None:
            raise self.connect_error

        parsed_body: Any = None
        if request.content:
            try:
                parsed_body = json.loads(request.content)
            except ValueError:
                parsed_body = request.content.decode("utf-8", errors="replace")
        self.requests.append((request.method, str(request.url.path), dict(request.headers), parsed_body))

        auth_err = self._check_auth(request)
        if auth_err is not None:
            return auth_err

        path = request.url.path
        method = request.method

        # Goals
        if path == "/api/ao/goals" and method == "GET":
            status_f = request.url.params.get("status")
            proj_f = request.url.params.get("project")
            goals = list(self.goals.values())
            if status_f:
                goals = [g for g in goals if g["status"] == status_f]
            if proj_f:
                goals = [g for g in goals if g["project"] == proj_f]
            goals.sort(key=lambda g: (g["priority"], g["id"]))
            return httpx.Response(200, json={"goals": goals, "total": len(goals)})

        if path == "/api/ao/goals" and method == "POST":
            self._goal_seq += 1
            gid = f"goal-{self._goal_seq}"
            goal = {
                "id": gid,
                "title": parsed_body["title"],
                "description": parsed_body.get("description", ""),
                "status": "active",
                "priority": parsed_body.get("priority", 50),
                "project": parsed_body.get("project", ""),
                "tags": parsed_body.get("tags", []),
            }
            self.goals[gid] = goal
            return httpx.Response(201, json={"goal": goal})

        if path.startswith("/api/ao/goals/") and method == "POST":
            parts = path.split("/")
            gid, action = parts[4], parts[5]
            goal = self.goals.get(gid)
            if goal is None:
                return httpx.Response(404, json={"error": {"code": "goal_not_found", "message": f"goal {gid} not found"}})
            if action == "pause":
                goal["status"] = "paused"
                goal["status_reason"] = (parsed_body or {}).get("reason", "")
                return httpx.Response(200, json={"goal": goal})
            if action == "resume":
                goal["status"] = "active"
                goal["status_reason"] = (parsed_body or {}).get("reason", "")
                return httpx.Response(200, json={"goal": goal})
            if action == "reprioritize":
                goal["priority"] = parsed_body["priority"]
                goal["status_reason"] = parsed_body.get("reason", "")
                return httpx.Response(200, json={"goal": goal})

        # Inbox (unified /api/v1/inbox and legacy /api/ao/inbox)
        if path in ("/api/v1/inbox", "/api/ao/inbox") and method == "GET":
            items = list(self.inbox)
            kind_f = request.url.params.get("kind")
            cat_f = request.url.params.get("category")
            sev_f = request.url.params.get("severity")
            proj_f = request.url.params.get("project")
            inc = request.url.params.get("include_resolved") == "true"
            if not inc:
                items = [i for i in items if i.get("status", "pending") == "pending"]
            if kind_f:
                items = [i for i in items if i["kind"] == kind_f]
            if cat_f:
                items = [i for i in items if i.get("category", "runtime") == cat_f]
            if sev_f:
                items = [i for i in items if i["severity"] == sev_f]
            if proj_f:
                items = [i for i in items if i.get("project") == proj_f]
            return httpx.Response(200, json={"items": items, "counts": {"total": len(items)}})

        # Gate decisions
        if path.startswith("/api/ao/gates/") and path.endswith("/decision") and method == "POST":
            gate_id = path.split("/")[4]
            if gate_id in self.gate_responses:
                st, body = self.gate_responses[gate_id]
                return httpx.Response(st, json=body)
            return httpx.Response(
                200,
                json={
                    "status": "resolved",
                    "audit_id": 42,
                    "gate_id": gate_id,
                    "decision": parsed_body["decision"],
                    "reason": parsed_body.get("reason", ""),
                    "comment": parsed_body.get("comment", ""),
                    "actor": {"key": "token|operator", "name": "API operator"},
                },
            )

        # Workstream events & commands
        if path.startswith("/api/ao/workstreams/") and path.endswith("/events") and method == "GET":
            ws_id = path.split("/")[4]
            if ws_id in self.stream_raises:
                raise self.stream_raises[ws_id]
            if ws_id not in self.stream_payloads:
                return httpx.Response(404, json={"error": {"code": "workstream_not_found", "message": f"unknown workstream {ws_id}"}})
            return httpx.Response(
                200,
                content=self.stream_payloads[ws_id].encode("utf-8"),
                headers={"content-type": "text/event-stream"},
            )

        if path.startswith("/api/ao/workstreams/") and path.endswith("/commands") and method == "POST":
            ws_id = path.split("/")[4]
            self.commands.append((ws_id, parsed_body))
            return httpx.Response(200, json={"ok": True, "op": parsed_body["op"]})

        return httpx.Response(404, json={"error": {"code": "not_found", "message": f"unknown route {method} {path}"}})


# Entrypoint & workstation boundary


def test_pyproject_exposes_ao_console_script():
    pyproject = Path(__file__).resolve().parents[2] / "pyproject.toml"
    data = tomllib.loads(pyproject.read_text(encoding="utf-8"))
    assert data["project"]["scripts"]["ao"] == "workbench.ao_cli:main"


def test_ao_requires_zero_local_kubeconfig_or_provider_api_keys():
    cp = FakeControlPlane()
    # Explicitly strip kubeconfig and LLM provider keys from the environment.
    minimal_env = {
        "AO_CONTROL_PLANE_URL": BASE_URL,
        "AO_API_TOKEN": API_TOKEN,
    }
    code, out, err = _invoke(["inbox", "--json"], transport=cp.transport(), env=minimal_env)
    assert code == EXIT_OK
    assert err == ""
    assert json.loads(out)["items"] == []


# ao goal


def test_ao_goal_lifecycle_add_list_pause_resume_reprioritize():
    cp = FakeControlPlane()

    code, out, err = _invoke(["goal", "list"], transport=cp.transport())
    assert code == EXIT_OK and "No goals found." in out and err == ""

    code, out, _ = _invoke(
        ["goal", "add", "Harden egress quotas", "--description", "Tighten per-workstream budgets", "--priority", "10", "--project", "core", "--tag", "security"],
        transport=cp.transport(),
    )
    assert code == EXIT_OK and "goal-1" in out and "priority=10" in out

    code, out, _ = _invoke(
        ["goal", "add", "Automate release notes", "--priority", "30", "--project", "ops", "--json"],
        transport=cp.transport(),
    )
    assert code == EXIT_OK
    added = json.loads(out)
    assert added["id"] == "goal-2" and added["priority"] == 30

    code, out, _ = _invoke(["goal", "pause", "goal-1", "--reason", "waiting on RFC"], transport=cp.transport())
    assert code == EXIT_OK and "Paused goal goal-1" in out
    assert cp.goals["goal-1"]["status"] == "paused"

    code, out, _ = _invoke(["goal", "resume", "goal-1", "--reason", "RFC approved"], transport=cp.transport())
    assert code == EXIT_OK and "Resumed goal goal-1" in out
    assert cp.goals["goal-1"]["status"] == "active"

    # Positional priority
    code, out, _ = _invoke(["goal", "reprioritize", "goal-2", "5", "--reason", "urgent release"], transport=cp.transport())
    assert code == EXIT_OK and "priority 5" in out
    assert cp.goals["goal-2"]["priority"] == 5

    # Option --priority
    code, out, _ = _invoke(["goal", "reprioritize", "goal-1", "--priority", "15"], transport=cp.transport())
    assert code == EXIT_OK and "priority 15" in out

    # Listed in priority order (5 before 15) in both table and JSON
    code, out, _ = _invoke(["goal", "list"], transport=cp.transport())
    assert code == EXIT_OK
    assert out.index("goal-2") < out.index("goal-1")

    code, out, _ = _invoke(["goal", "list", "--project", "ops", "--json"], transport=cp.transport())
    assert code == EXIT_OK
    listed = json.loads(out)
    assert [g["id"] for g in listed["goals"]] == ["goal-2"]


def test_ao_goal_reprioritize_missing_priority_returns_usage_error():
    cp = FakeControlPlane()
    code, _out, err = _invoke(["goal", "reprioritize", "goal-1"], transport=cp.transport())
    assert code == EXIT_USAGE
    assert "priority" in err.lower()


# ao inbox


def test_ao_inbox_ranked_table_and_json_cover_all_attention_kinds():
    cp = FakeControlPlane()
    cp.inbox = [
        {
            "id": "arch-1",
            "kind": "arch_boundary",
            "source": "arch-boundary",
            "severity": "medium",
            "title": "Allow cp-egress telemetry exporter module",
            "status": "pending",
            "decision_mode": "signed_git",
            "decision_command": "planlib decide approve arch/egress-telemetry --by <you>",
            "workstream_id": "ws-arch",
            "gate_id": "arch-1",
            "created_at": 100.0,
        },
        {
            "id": "inc-9",
            "kind": "incident_brief",
            "source": "ops-triage",
            "severity": "critical",
            "title": "CNPG primary failover stall on p1",
            "status": "pending",
            "decision_mode": "runtime_hitl",
            "workstream_id": "ws-triage-9",
            "gate_id": "gate-inc-9",
            "created_at": 300.0,
        },
        {
            "id": "promo-4",
            "kind": "release_promotion",
            "source": "release-steward",
            "severity": "high",
            "title": "Promote workbench v0.4.2 to prod",
            "status": "pending",
            "decision_mode": "runtime_hitl",
            "workstream_id": "ws-rel-4",
            "gate_id": "gate-promo-4",
            "url": "https://github.com/ortusnova/agentic-orchestration/pull/402",
            "created_at": 250.0,
        },
        {
            "id": "hitl-7",
            "kind": "hitl_gate",
            "source": "hatchet",
            "severity": "high",
            "title": "Approve destructive schema cleanup",
            "status": "pending",
            "decision_mode": "runtime_hitl",
            "workstream_id": "ws-db-7",
            "gate_id": "gate-hitl-7",
            "created_at": 200.0,
        },
    ]

    code, out, err = _invoke(["inbox"], transport=cp.transport())
    assert code == EXIT_OK and err == ""
    # Ranked order: critical incident_brief -> high hitl_gate -> high release_promotion -> medium arch_boundary
    assert out.index("inc-9") < out.index("hitl-7") < out.index("promo-4") < out.index("arch-1")
    assert "ao approve gate-inc-9" in out
    assert "ao attach ws-triage-9" in out
    assert "planlib decide approve arch/egress-telemetry" in out

    code, out, err = _invoke(["inbox", "--json"], transport=cp.transport())
    assert code == EXIT_OK and err == ""
    data = json.loads(out)
    assert [i["id"] for i in data["items"]] == ["inc-9", "hitl-7", "promo-4", "arch-1"]

    code, out, _ = _invoke(["inbox", "--kind", "release_promotion", "--json"], transport=cp.transport())
    assert code == EXIT_OK
    assert [i["id"] for i in json.loads(out)["items"]] == ["promo-4"]


# ao approve / ao reject


def test_ao_approve_and_reject_runtime_hitl_gates():
    cp = FakeControlPlane()

    code, out, err = _invoke(
        ["approve", "gate-promo-4", "--reason", "canary green", "--comment", "LGTM"],
        transport=cp.transport(),
    )
    assert code == EXIT_OK and err == ""
    assert "gate-promo-4 approved" in out and "audit #42" in out
    last_body = cp.requests[-1][3]
    assert last_body == {"decision": "approve", "reason": "canary green", "comment": "LGTM"}

    code, out, err = _invoke(
        ["reject", "gate-hitl-7", "--reason", "missing rollback plan", "--json"],
        transport=cp.transport(),
    )
    assert code == EXIT_OK and err == ""
    parsed = json.loads(out)
    assert parsed["decision"] == "reject" and parsed["audit_id"] == 42


def test_ao_approve_signed_decision_handoff_via_409_and_200():
    cp = FakeControlPlane()
    cp.gate_responses["arch-1"] = (
        409,
        {
            "error": {
                "code": "signed_decisions",
                "message": "run planlib decide on your own workstation with your signing key",
                "command": "planlib decide approve arch/egress-telemetry --by <you>",
                "gate_id": "arch-1",
                "decision": "approve",
            }
        },
    )
    cp.gate_responses["arch-2"] = (
        200,
        {
            "status": "handoff_required",
            "message": "requires signed git decision",
            "command": "planlib decide withdraw arch/old-boundary --by <you> --reason \"...\"",
        },
    )

    code, out, err = _invoke(["approve", "arch-1"], transport=cp.transport())
    assert code == EXIT_OK and err == ""
    assert "Signed-decision handoff required" in out
    assert "planlib decide approve arch/egress-telemetry --by <you>" in out

    code, out, err = _invoke(["reject", "arch-2", "--json"], transport=cp.transport())
    assert code == EXIT_OK and err == ""
    payload = json.loads(out)
    assert payload["status"] == "handoff_required"
    assert "planlib decide withdraw arch/old-boundary" in payload["command"]


def test_ao_approve_error_on_missing_or_already_resolved_gate():
    cp = FakeControlPlane()
    cp.gate_responses["gate-gone"] = (
        404,
        {"error": {"code": "gate_not_found", "message": "gate-gone was not found"}},
    )
    code, _out, err = _invoke(["approve", "gate-gone"], transport=cp.transport())
    assert code == EXIT_ERROR
    assert "404" in err and "gate-gone" in err


# ao attach


def test_ao_attach_streams_sse_and_sends_steering_commands():
    cp = FakeControlPlane()
    sse_body = (
        ": keepalive\n\n"
        'id: 1\nevent: run\ndata: {"session_id":"s-1","stage":"implement"}\n\n'
        f"id: 2\ndata: {json.dumps(update(2, 'Investigating test failure...'))}\n\n"
        'id: 3\nevent: ended\ndata: {"identifier":"ws-42"}\n\n'
    )
    cp.stream_payloads["ws-42"] = sse_body

    stdin = io.StringIO("focus on migration rollback\n/permit allow_once\n/handback\n")
    code, out, err = _invoke(
        ["attach", "ws-42", "--last-event-id", "0"],
        transport=cp.transport(),
        stdin=stdin,
    )
    assert code == EXIT_OK
    assert "[run] session=s-1 stage=implement" in out
    assert "Investigating test failure..." in out
    assert "[ended] ws-42" in out
    assert "[ao] sent steer to ws-42" in err
    # Verify Last-Event-ID header was forwarded
    stream_req = next(r for r in cp.requests if r[1].endswith("/events"))
    assert stream_req[2].get("last-event-id") == "0"
    assert cp.commands == [
        ("ws-42", {"op": "steer", "text": "focus on migration rollback"}),
        ("ws-42", {"op": "permit", "option": "allow_once"}),
        ("ws-42", {"op": "handback"}),
    ]


def test_ao_attach_json_ndjson_and_one_shot_steer_and_interrupt():
    cp = FakeControlPlane()
    cp.stream_payloads["ws-9"] = (
        'id: 10\nevent: run\ndata: {"session_id":"s-9","stage":"verify"}\n\n'
        'id: 11\nevent: ended\ndata: {"identifier":"ws-9"}\n\n'
    )

    code, out, err = _invoke(["attach", "ws-9", "--read-only", "--json"], transport=cp.transport())
    assert code == EXIT_OK and err == ""
    events = [json.loads(line) for line in out.strip().splitlines()]
    assert [e["event"] for e in events] == ["run", "ended"]
    assert events[0]["id"] == "10"

    code, out, _ = _invoke(["attach", "ws-9", "--steer", "run smoke check", "--no-follow"], transport=cp.transport())
    assert code == EXIT_OK and "Sent steer to ws-9" in out

    code, out, _ = _invoke(["attach", "ws-9", "--interrupt", "--json"], transport=cp.transport())
    assert code == EXIT_OK
    assert json.loads(out)["op"] == "interrupt"
    assert cp.commands == [
        ("ws-9", {"op": "steer", "text": "run smoke check"}),
        ("ws-9", {"op": "interrupt"}),
    ]


def test_ao_attach_keyboard_interrupt_sends_broker_interrupt_unless_read_only():
    cp = FakeControlPlane()
    cp.stream_raises["ws-live"] = KeyboardInterrupt()

    # Interactive attach: KeyboardInterrupt sends {"op": "interrupt"} and detaches cleanly
    code, _out, err = _invoke(["attach", "ws-live"], transport=cp.transport())
    assert code == EXIT_INTERRUPTED
    assert "sent interrupt to ws-live" in err
    assert cp.commands == [("ws-live", {"op": "interrupt"})]

    # Read-only attach: KeyboardInterrupt detaches WITHOUT interrupting the remote session
    cp.commands.clear()
    code, _out, err = _invoke(["attach", "ws-live", "--read-only"], transport=cp.transport())
    assert code == EXIT_INTERRUPTED
    assert "detached from ws-live" in err
    assert cp.commands == []


# Auth & transport failure handling


def test_ao_auth_and_config_failures_never_leak_secrets(tmp_path):
    cp = FakeControlPlane()

    # Missing control-plane URL -> EXIT_USAGE
    code, _out, err = _invoke(["inbox"], transport=cp.transport(), env={})
    assert code == EXIT_USAGE and "AO_CONTROL_PLANE_URL" in err

    # Wrong bearer token -> HTTP 401 -> EXIT_AUTH, secret redacted
    bad_token = "super-secret-wrong-token-999"
    code, out, err = _invoke(
        ["inbox"],
        transport=cp.transport(),
        env={"AO_CONTROL_PLANE_URL": BASE_URL, "AO_API_TOKEN": bad_token},
    )
    assert code == EXIT_AUTH
    assert "401" in err and "authentication failed" in err
    assert bad_token not in out and bad_token not in err

    # HTTP 403 forbidden -> EXIT_AUTH
    cp.forced_status = 403
    cp.forced_body = {"error": {"code": "role_required", "message": "this needs the approver role"}}
    code, _out, err = _invoke(["approve", "gate-1"], transport=cp.transport())
    assert code == EXIT_AUTH
    assert "403" in err and "permission denied" in err

    # Transport error -> EXIT_ERROR, no traceback
    cp.forced_status = None
    cp.connect_error = httpx.ConnectError(f"failed talking to {BASE_URL} with {API_TOKEN}")
    code, _out, err = _invoke(["goal", "list"], transport=cp.transport())
    assert code == EXIT_ERROR
    assert "cannot reach control plane" in err
    assert API_TOKEN not in err

    # Token file + cookie auth modes
    tok_file = tmp_path / "ao.token"
    tok_file.write_text(API_TOKEN + "\n", encoding="utf-8")
    cp_ok = FakeControlPlane()
    code, _out, err = _invoke(
        ["--token-file", str(tok_file), "inbox"],
        transport=cp_ok.transport(),
        env={"AO_CONTROL_PLANE_URL": BASE_URL},
    )
    assert code == EXIT_OK and err == ""

    cp_cookie = FakeControlPlane(required_token="", required_cookie="signed-cookie-abc")
    code, _out, err = _invoke(
        ["inbox"],
        transport=cp_cookie.transport(),
        env={"AO_CONTROL_PLANE_URL": BASE_URL, "AO_SESSION_COOKIE": "signed-cookie-abc"},
    )
    assert code == EXIT_OK and err == ""


# Escalation notification emitter (webhook, ntfy, pushover, pluggable, retries, dedup)


@pytest.mark.anyio
async def test_escalation_emitter_strictly_filters_human_attention_creations():
    calls: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append(request)
        return httpx.Response(200, json={"ok": True})

    emitter = EscalationEmitter(
        WebhookBackend("https://hooks.example.test/ao", token="hook-secret"),
        transport=httpx.MockTransport(handler),
    )
    try:
        # Non-attention items and non-creation events MUST NOT fire
        suppressed_cases = [
            ({"id": "g-1", "kind": "goal", "title": "New goal"}, "created", "not_attention_kind"),
            ({"id": "hb-1", "kind": "heartbeat", "title": "Alive"}, "created", "not_attention_kind"),
            ({"id": "inc-1", "kind": "incident_brief", "title": "Updated brief"}, "updated", "not_created_event"),
            ({"id": "inc-1", "kind": "incident_brief", "title": "Resolved", "status": "resolved"}, "created", "not_pending"),
            ({"id": "promo-dev", "kind": "release_promotion", "title": "Promote to staging", "environment": "staging"}, "created", "not_prod_promotion"),
            ({"id": "promo-notready", "kind": "release_promotion", "title": "Draft", "prod_ready": False}, "created", "not_prod_promotion"),
            ({"id": "arch-auto", "kind": "arch_boundary", "title": "Auto", "requires_human": False}, "created", "does_not_require_human"),
        ]
        for item, ev, expected_reason in suppressed_cases:
            res = await emitter.emit(item, event=ev)
            assert res.sent is False and res.attempts == 0 and res.reason == expected_reason
        assert calls == []

        # Genuine human-attention creations MUST fire
        attention_items = [
            {"id": "inc-1", "kind": "incident_brief", "severity": "critical", "title": "DB failover stalled", "source": "ops-triage"},
            {"id": "promo-1", "kind": "release_promotion", "severity": "high", "title": "Prod release v1.2", "environment": "prod"},
            {"id": "arch-1", "kind": "arch_boundary", "severity": "medium", "title": "New cross-repo interface"},
            {"id": "gate-1", "kind": "hitl_gate", "severity": "high", "title": "Hatchet approval required"},
        ]
        for item in attention_items:
            res = await emitter.emit(item, event="created")
            assert res.sent is True and res.attempts == 1 and res.status_code == 200
        assert len(calls) == 4
        assert calls[0].headers["authorization"] == "Bearer hook-secret"
        first_body = json.loads(calls[0].content)
        assert first_body["event_type"] == "attention.created"
        assert first_body["kind"] == "incident_brief"
    finally:
        await emitter.aclose()


@pytest.mark.anyio
async def test_escalation_emitter_ntfy_pushover_and_custom_pluggable_backend():
    seen: list[tuple[str, dict[str, str], bytes]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append((str(request.url), dict(request.headers), request.content))
        return httpx.Response(200)

    item = {
        "id": "promo-9",
        "kind": "release_promotion",
        "severity": "critical",
        "title": "Prod cutover ready",
        "summary": "All canary checks green",
        "workstream_id": "ws-rel-9",
        "url": "https://workbench.example.test/pr/9",
    }

    # ntfy backend
    ntfy = EscalationEmitter(
        NtfyBackend("https://ntfy.example.test/ao-ops", token="tk_ntfy"),
        transport=httpx.MockTransport(handler),
    )
    try:
        res = await ntfy.emit(item)
        assert res.sent is True
        url, headers, body = seen[-1]
        assert url == "https://ntfy.example.test/ao-ops"
        assert headers["priority"] == "urgent"
        assert headers["click"] == "https://workbench.example.test/pr/9"
        assert headers["authorization"] == "Bearer tk_ntfy"
        assert "Prod cutover ready" in headers["title"]
        assert b"All canary checks green" in body
    finally:
        await ntfy.aclose()

    # Pushover backend
    pushover = EscalationEmitter(
        PushoverBackend("app-tok", "user-key", url="https://pushover.example.test/1/messages.json"),
        transport=httpx.MockTransport(handler),
    )
    try:
        res = await pushover.emit(item)
        assert res.sent is True
        url, _headers, body = seen[-1]
        assert url == "https://pushover.example.test/1/messages.json"
        text = body.decode("utf-8")
        assert "token=app-tok" in text and "user=user-key" in text and "priority=1" in text
    finally:
        await pushover.aclose()

    # Pluggable custom backend
    class CustomBackend:
        kind = "custom_pager"

        def prepare(self, payload: dict[str, Any], dedup_key: str) -> PreparedPost:
            return PreparedPost(
                url="https://pager.example.test/trigger",
                headers={"X-Custom-Dedup": dedup_key},
                json_body={"alert": payload["title"]},
            )

    from workbench import escalations as esc_mod

    register_backend("custom_pager", lambda **_kw: CustomBackend())
    try:
        custom = EscalationEmitter(build_backend("custom_pager"), transport=httpx.MockTransport(handler))
        try:
            res = await custom.emit(item)
            assert res.sent is True
            assert seen[-1][0] == "https://pager.example.test/trigger"
            assert json.loads(seen[-1][2]) == {"alert": "Prod cutover ready"}
        finally:
            await custom.aclose()
    finally:
        esc_mod._BACKENDS.pop("custom_pager", None)


@pytest.mark.anyio
async def test_escalation_emitter_bounded_retries_and_deduplication(tmp_path):
    now = [1000.0]
    sleeps: list[float] = []
    outcomes: list[Any] = [
        httpx.ConnectError("transient dns hiccup"),
        httpx.Response(503),
        httpx.Response(202),
    ]

    async def fake_sleep(delay: float) -> None:
        sleeps.append(delay)

    def handler(_request: httpx.Request) -> httpx.Response:
        nxt = outcomes.pop(0)
        if isinstance(nxt, Exception):
            raise nxt
        return nxt

    dedup_file = tmp_path / "escalations.json"
    emitter = EscalationEmitter(
        WebhookBackend("https://hooks.example.test/retry"),
        max_retries=2,
        backoff_base=0.1,
        backoff_max=0.5,
        dedup_ttl_seconds=600.0,
        dedup_path=dedup_file,
        transport=httpx.MockTransport(handler),
        clock=lambda: now[0],
        sleep=fake_sleep,
    )
    item = {"id": "inc-77", "kind": "incident_brief", "severity": "critical", "title": "Ingress 502 spike"}
    try:
        # Succeeds on 3rd attempt (initial + 2 bounded retries)
        res1 = await emitter.emit(item)
        assert res1.sent is True and res1.attempts == 3 and res1.status_code == 202
        assert sleeps == [0.1, 0.2]

        # Duplicate within TTL is suppressed without making any HTTP call
        res2 = await emitter.emit(item)
        assert res2.sent is False and res2.deduplicated is True and res2.attempts == 0
    finally:
        await emitter.aclose()

    # Restarted emitter reloads persisted dedup file and still suppresses within TTL
    outcomes.extend([httpx.Response(200), httpx.Response(400), httpx.Response(500), httpx.Response(500)])
    emitter2 = EscalationEmitter(
        WebhookBackend("https://hooks.example.test/retry"),
        max_retries=1,
        dedup_ttl_seconds=600.0,
        dedup_path=dedup_file,
        transport=httpx.MockTransport(handler),
        clock=lambda: now[0],
        sleep=fake_sleep,
    )
    try:
        still_dup = await emitter2.emit(item)
        assert still_dup.deduplicated is True and still_dup.attempts == 0

        # Advance past TTL -> fires again
        now[0] += 601.0
        resent = await emitter2.emit(item)
        assert resent.sent is True and resent.attempts == 1

        # Non-retryable 400 fails immediately without retrying and does NOT poison dedup
        bad_item = {"id": "arch-bad", "kind": "arch_boundary", "title": "Bad payload"}
        r400 = await emitter2.emit(bad_item)
        assert r400.sent is False and r400.attempts == 1 and r400.status_code == 400

        # Retryable 500 stops strictly at max_retries + 1 = 2 attempts
        r500 = await emitter2.emit(bad_item)
        assert r500.sent is False and r500.attempts == 2 and r500.status_code == 500
    finally:
        await emitter2.aclose()


def test_config_validates_escalation_emitter_settings():
    base = {"WORKBENCH_SORTIE_URL": "http://sortie.test", "WORKBENCH_SECRET_KEY": "k", "WORKBENCH_AUTH_MODE": "proxy"}
    cfg = Config.from_env({
        **base,
        "WORKBENCH_OPERATOR_TOKEN": "op-tok",
        "WORKBENCH_ESCALATION_KIND": "ntfy",
        "WORKBENCH_ESCALATION_URL": "https://ntfy.example.test/ops",
        "WORKBENCH_ESCALATION_MAX_RETRIES": "2",
        "WORKBENCH_ESCALATION_DEDUP_SECONDS": "120",
    })
    assert cfg.operator_token == "op-tok"
    assert cfg.escalation_kind == "ntfy"
    assert cfg.escalation_max_retries == 2
    assert cfg.escalation_dedup_seconds == 120.0

    with pytest.raises(ConfigError, match="WORKBENCH_ESCALATION_KIND"):
        Config.from_env({**base, "WORKBENCH_ESCALATION_KIND": "carrier_pigeon"})

    with pytest.raises(ConfigError, match="WORKBENCH_ESCALATION_URL"):
        Config.from_env({**base, "WORKBENCH_ESCALATION_KIND": "webhook"})

    with pytest.raises(ConfigError, match="WORKBENCH_ESCALATION_TOKEN"):
        Config.from_env({**base, "WORKBENCH_ESCALATION_KIND": "pushover"})


# Full end-to-end scenario against workbench FastAPI app (no network, no local secrets)


@pytest.mark.anyio
async def test_end_to_end_scenario_goal_inbox_approve_attach_and_escalation(store):
    billing(store)
    fake_sortie = FakeSortie()
    b1 = running(fake_sortie, "billing/b1")
    brokers = FakeBrokers()
    broker_url = brokers.add(
        "broker-ao.test",
        "broker-secret-1",
        [update(1, "Evaluating billing promotion checklist")],
        after=lambda: fake_sortie.running.clear(),
    )
    fake_sortie.run(b1["identifier"], "sess-ao-1", stage="implement", broker=broker_url, token="broker-secret-1")

    webhook_posts: list[dict[str, Any]] = []

    def webhook_handler(request: httpx.Request) -> httpx.Response:
        webhook_posts.append(json.loads(request.content))
        return httpx.Response(200, json={"ok": True})

    emitter = EscalationEmitter(
        WebhookBackend("https://hooks.example.test/escalations"),
        transport=httpx.MockTransport(webhook_handler),
    )
    cfg = make_config(store.root, operator_token=API_TOKEN)
    app = create_app(
        cfg,
        validate=validate_offline,
        sortie=fake_sortie.client(),
        broker_transport=brokers.transport(),
        escalation_emitter=emitter,
    )

    with TestClient(app) as tc:
        sign_in(tc)
        settle(tc)

        # Seed human-attention inbox items through the authenticated control plane API
        headers = {"Authorization": f"Bearer {API_TOKEN}"}
        r_inc = tc.post(
            "/api/ao/inbox",
            headers=headers,
            json={
                "id": "inc-e2e",
                "kind": "incident_brief",
                "source": "ops-triage",
                "severity": "critical",
                "title": "High error rate on checkout",
                "summary": "5xx exceeded 2% for 5m",
                "workstream_id": b1["identifier"],
                "gate_id": "gate-inc-e2e",
            },
        )
        assert r_inc.status_code == 201 and r_inc.json()["escalation"]["sent"] is True

        # Re-posting the same item id is idempotent and does NOT fire a duplicate push
        r_inc_dup = tc.post(
            "/api/ao/inbox",
            headers=headers,
            json={
                "id": "inc-e2e",
                "kind": "incident_brief",
                "title": "High error rate on checkout",
            },
        )
        assert r_inc_dup.status_code == 200 and r_inc_dup.json()["created"] is False

        # Staging promotion does NOT fire an escalation push
        r_stg = tc.post(
            "/api/ao/inbox",
            headers=headers,
            json={
                "id": "promo-stg",
                "kind": "release_promotion",
                "source": "release-steward",
                "severity": "low",
                "title": "Staging promotion",
                "environment": "staging",
            },
        )
        assert r_stg.status_code == 201 and r_stg.json()["escalation"]["sent"] is False

        # Prod promotion + arch-boundary signed proposal DO fire escalation pushes
        r_prod = tc.post(
            "/api/ao/inbox",
            headers=headers,
            json={
                "id": "promo-prod",
                "kind": "release_promotion",
                "source": "release-steward",
                "severity": "high",
                "title": "Promote v2.1.0 to prod",
                "environment": "prod",
                "gate_id": "gate-prod-210",
            },
        )
        assert r_prod.status_code == 201 and r_prod.json()["escalation"]["sent"] is True

        r_arch = tc.post(
            "/api/ao/inbox",
            headers=headers,
            json={
                "id": "arch-e2e",
                "kind": "arch_boundary",
                "source": "arch-boundary",
                "severity": "medium",
                "title": "Split billing adapter boundary",
                "decision_mode": "signed_git",
                "decision_command": "planlib decide approve billing/b1 --by <you>",
                "gate_id": "gate-arch-e2e",
            },
        )
        assert r_arch.status_code == 201 and r_arch.json()["escalation"]["sent"] is True
        assert [p["id"] for p in webhook_posts] == ["inc-e2e", "promo-prod", "arch-e2e"]

        # Now drive the full operator scenario with the thin `ao` CLI over ASGI transport
        asgi_transport = httpx.ASGITransport(app=app)
        cli_env = {"AO_CONTROL_PLANE_URL": "http://testserver", "AO_API_TOKEN": API_TOKEN}

        # 1. Submit a goal (triggers ZERO escalation pushes)
        out, err = io.StringIO(), io.StringIO()
        rc = await run_async(
            ["goal", "add", "Keep prod SLO >= 99.9%", "--priority", "1", "--json"],
            env=cli_env,
            transport=asgi_transport,
            stdout=out,
            stderr=err,
        )
        assert rc == EXIT_OK and err.getvalue() == ""
        assert json.loads(out.getvalue())["priority"] == 1
        assert len(webhook_posts) == 3

        # 2. Review unified ranked inbox (runtime + projected backlog)
        out, err = io.StringIO(), io.StringIO()
        rc = await run_async(["inbox", "--json"], env=cli_env, transport=asgi_transport, stdout=out, stderr=err)
        assert rc == EXIT_OK
        ranked_ids = [item["id"] for item in json.loads(out.getvalue())["items"]]
        assert ranked_ids == [
            "inc-e2e",
            "promo-prod",
            "backlog:store:draft-batch:accounts",
            "arch-e2e",
            "promo-stg",
        ]

        # Runtime-only filter isolates runtime execution items
        out, err = io.StringIO(), io.StringIO()
        rc = await run_async(
            ["inbox", "--category", "runtime", "--json"],
            env=cli_env,
            transport=asgi_transport,
            stdout=out,
            stderr=err,
        )
        assert rc == EXIT_OK
        assert [item["id"] for item in json.loads(out.getvalue())["items"]] == [
            "inc-e2e",
            "promo-prod",
            "arch-e2e",
            "promo-stg",
        ]

        # 3. Approve runtime HITL promotion gate (audited)
        out, err = io.StringIO(), io.StringIO()
        rc = await run_async(
            ["approve", "gate-prod-210", "--reason", "metrics healthy", "--json"],
            env=cli_env,
            transport=asgi_transport,
            stdout=out,
            stderr=err,
        )
        assert rc == EXIT_OK
        dec = json.loads(out.getvalue())
        assert dec["status"] == "resolved" and dec["decision"] == "approve"
        assert len(app.state.ao_store.gate_audits("gate-prod-210")) == 1

        # 4. Signed-git arch-boundary proposal hands off to planlib decide (approve and reject)
        out, err = io.StringIO(), io.StringIO()
        rc = await run_async(
            ["approve", "gate-arch-e2e", "--json"],
            env=cli_env,
            transport=asgi_transport,
            stdout=out,
            stderr=err,
        )
        assert rc == EXIT_OK
        handoff = json.loads(out.getvalue())
        assert handoff["status"] == "handoff_required"
        assert handoff["command"] == "planlib decide approve billing/b1 --by <you>"

        out, err = io.StringIO(), io.StringIO()
        rc = await run_async(
            ["reject", "gate-arch-e2e", "--json"],
            env=cli_env,
            transport=asgi_transport,
            stdout=out,
            stderr=err,
        )
        assert rc == EXIT_OK
        reject_handoff = json.loads(out.getvalue())
        assert reject_handoff["status"] == "handoff_required"
        assert reject_handoff["command"] == 'planlib decide withdraw billing/b1 --by <you> --reason "..."'

        # Escalation kind is accepted by /api/ao/inbox, fires push, and filters in `ao inbox --kind escalation`
        r_esc = tc.post(
            "/api/ao/inbox",
            headers=headers,
            json={
                "id": "esc-e2e",
                "kind": "escalation",
                "source": "ops-triage",
                "severity": "critical",
                "title": "Budget circuit breaker tripped",
            },
        )
        assert r_esc.status_code == 201 and r_esc.json()["escalation"]["sent"] is True
        out, err = io.StringIO(), io.StringIO()
        rc = await run_async(
            ["inbox", "--kind", "escalation", "--json"],
            env=cli_env,
            transport=asgi_transport,
            stdout=out,
            stderr=err,
        )
        assert rc == EXIT_OK
        assert [i["id"] for i in json.loads(out.getvalue())["items"]] == ["esc-e2e"]

        # 5. Attach & steer live acp-broker session through control plane
        out, err = io.StringIO(), io.StringIO()
        rc = await run_async(
            ["attach", b1["identifier"], "--steer", "verify rollback script"],
            env=cli_env,
            transport=asgi_transport,
            stdout=out,
            stderr=err,
        )
        assert rc == EXIT_OK
        assert "Evaluating billing promotion checklist" in out.getvalue()
        assert brokers.commands == [("broker-ao.test", {"op": "steer", "text": "verify rollback script"})]
