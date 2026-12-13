"""Comprehensive unit & integration tests for interactive sandbox sessions.

Covers:
- CNPG/SQLite ``interactive_sessions`` persistence & cross-user isolation
- ``session_profiles`` capability minting (``workclasses.json`` ∩ Authentik ``groups``)
  auto-allowing ``/workspace`` tools while failing closed on ``protected_paths``
  and unapproved external scopes
- REST endpoints: ``POST/GET/DELETE /api/v1/sessions``, ``GET /api/v1/models``,
  ``POST /api/v1/sessions/{id}/{checkpoint,stop,grant}``,
  ``GET /api/v1/sessions/{id}/events``, ``POST /api/v1/sessions/{id}/commands``,
  ``POST /api/v1/auth/{connect,revoke}``
- Standard ACP-over-WebSocket (``/api/v1/acp``: ``initialize``, ``session/new``,
  ``session/list``, ``session/load``, ``session/set_config_option``,
  ``session/prompt``, ``session/cancel``) authenticated via Authentik OIDC
- Fake Hatchet lease routing (``nested: false`` -> ``gVisor`` warm pool,
  ``nested: true`` -> ``taichi`` ``smolvm``), idle checkpoint/hibernation,
  and transparent auto-resume on next prompt
- OTLP trace export carrying ``session.mode=interactive``
- Thin CLI: ``ao login`` (PKCE & Device Flow), ``ao session``, ``ao auth connect/revoke``,
  and ``ao acp-proxy`` stdio-to-WebSocket shim leaving local workstation sessions untouched
"""

from __future__ import annotations

import asyncio
import io
import json
import os
import stat
import time
from collections.abc import Mapping
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlparse

import httpx
import pytest
from fastapi.testclient import TestClient
from joserfc import jwt
from joserfc.jwk import KeySet, RSAKey
from starlette.websockets import WebSocketDisconnect

from workbench.ao_cli import EXIT_OK, run_async
from workbench.ao_interactive import SimpleWebSocketClient, derive_acp_ws_url
from workbench.app import create_app
from workbench.egress import ACPGatewayClient
from workbench.interactive_sessions import (
    CheckpointResult,
    LeaseHandle,
    OTLPInteractiveExporter,
    SESSION_MODE_INTERACTIVE,
)
from workbench.oidc import OIDCClient
from workbench.session_profiles import (
    InteractiveSessionProfile,
    SessionProfileEngine,
    WorkclassSpec,
    evaluate_capability_action,
)
from .conftest import make_config

ISSUER = "https://auth.example"
CLIENT_ID = "workbench"
CLIENT_SECRET = "authentik-client-secret-0123456789"
REDIRECT = "http://testserver/api/auth/callback"


class FakeAuthentikOIDC:
    """Fake Authentik OIDC provider supporting PKCE, Device Flow (RFC 8628), and JWKS."""

    def __init__(self) -> None:
        self.key = RSAKey.generate_key(2048, parameters={"kid": "ak-1", "alg": "RS256", "use": "sig"})
        self.codes: dict[str, dict[str, Any]] = {}
        self.device_codes: dict[str, dict[str, Any]] = {}
        self.device_polls: dict[str, int] = {}

    def issue_jwt(
        self,
        *,
        sub: str = "ana",
        username: str = "ana",
        name: str = "Ana Ruiz",
        email: str = "ana@example.com",
        groups: list[str] | None = None,
        nonce: str | None = None,
        ttl: int = 3600,
    ) -> str:
        now = int(time.time())
        claims: dict[str, Any] = {
            "iss": ISSUER,
            "aud": CLIENT_ID,
            "sub": sub,
            "preferred_username": username,
            "name": name,
            "email": email,
            "groups": ["eng", "plan-approvers"] if groups is None else groups,
            "iat": now,
            "exp": now + ttl,
        }
        if nonce:
            claims["nonce"] = nonce
        return jwt.encode({"alg": "RS256", "kid": self.key.kid}, claims, self.key)

    def authorize_pkce(self, auth_url: str, *, sub: str = "ana", groups: list[str] | None = None) -> tuple[str, str]:
        q = {k: v[0] for k, v in parse_qs(urlparse(auth_url).query).items()}
        assert q["code_challenge_method"] == "S256"
        code = f"pkce-code-{len(self.codes) + 1}"
        self.codes[code] = {
            "nonce": q.get("nonce", ""),
            "challenge": q["code_challenge"],
            "sub": sub,
            "groups": ["eng", "plan-approvers"] if groups is None else groups,
        }
        return code, q["state"]

    def handler(self, request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path == "/.well-known/openid-configuration":
            return httpx.Response(
                200,
                json={
                    "issuer": ISSUER,
                    "authorization_endpoint": f"{ISSUER}/authorize",
                    "token_endpoint": f"{ISSUER}/token",
                    "device_authorization_endpoint": f"{ISSUER}/device/auth",
                    "jwks_uri": f"{ISSUER}/jwks",
                    "end_session_endpoint": f"{ISSUER}/logout",
                },
            )
        if path == "/jwks":
            return httpx.Response(200, json=KeySet([self.key]).as_dict(private=False))
        if path == "/device/auth":
            dcode = f"dev-code-{len(self.device_codes) + 1}"
            self.device_codes[dcode] = {"sub": "ana", "groups": ["eng", "plan-approvers"]}
            self.device_polls[dcode] = 0
            return httpx.Response(
                200,
                json={
                    "device_code": dcode,
                    "user_code": "ABCD-1234",
                    "verification_uri": f"{ISSUER}/device",
                    "verification_uri_complete": f"{ISSUER}/device?user_code=ABCD-1234",
                    "expires_in": 300,
                    "interval": 1,
                },
            )
        if path == "/token":
            form = {k: v[0] for k, v in parse_qs(request.content.decode()).items()}
            grant_type = form.get("grant_type", "")
            if grant_type == "authorization_code":
                grant = self.codes.pop(form.get("code", ""), None)
                if grant is None:
                    return httpx.Response(400, json={"error": "invalid_grant"})
                tok = self.issue_jwt(
                    sub=grant["sub"],
                    username=grant["sub"],
                    groups=grant["groups"],
                    nonce=grant["nonce"],
                )
                return httpx.Response(
                    200,
                    json={"id_token": tok, "access_token": tok, "token_type": "Bearer", "expires_in": 3600},
                )
            if grant_type == "urn:ietf:params:oauth:grant-type:device_code":
                dcode = form.get("device_code", "")
                info = self.device_codes.get(dcode)
                if info is None:
                    return httpx.Response(400, json={"error": "expired_token"})
                self.device_polls[dcode] += 1
                if self.device_polls[dcode] == 1:
                    return httpx.Response(400, json={"error": "authorization_pending"})
                tok = self.issue_jwt(sub=info["sub"], username=info["sub"], groups=info["groups"])
                return httpx.Response(
                    200,
                    json={"id_token": tok, "access_token": tok, "token_type": "Bearer", "expires_in": 3600},
                )
        return httpx.Response(404)

    def transport(self) -> httpx.MockTransport:
        return httpx.MockTransport(self.handler)


class FakeHatchetClient:
    """Fake Hatchet client recording interactive:sandbox-lease calls and routing."""

    def __init__(self) -> None:
        self.starts: list[dict[str, Any]] = []
        self.checkpoints: list[dict[str, Any]] = []
        self.resumes: list[dict[str, Any]] = []
        self.stops: list[dict[str, Any]] = []
        self._seq = 0

    async def aclose(self) -> None:
        return None

    async def start_lease(self, spec: Mapping[str, Any]) -> LeaseHandle:
        self._seq += 1
        nested = bool(spec.get("nested"))
        backend = "smolvm" if nested else "gvisor"
        worker_id = "taichi" if nested else "talos-gvisor-warm-1"
        self.starts.append(dict(spec))
        return LeaseHandle(
            hatchet_run_id=f"hatchet-run-{self._seq}",
            sandbox_id=f"sb-{backend}-{self._seq}",
            backend=backend,
            worker_id=worker_id,
            broker_url="",
            acp_session_id=str(spec.get("session_id") or f"acp-{self._seq}"),
            warm_pool=not nested,
        )

    async def checkpoint_lease(
        self,
        session_id: str,
        hatchet_run_id: str,
        *,
        hibernate: bool = False,
    ) -> CheckpointResult:
        self._seq += 1
        ref = f"ckpt-{session_id}-{self._seq}"
        self.checkpoints.append({"session_id": session_id, "run_id": hatchet_run_id, "hibernate": hibernate, "ref": ref})
        return CheckpointResult(checkpoint_ref=ref, hibernated=hibernate, bytes_synced=4096)

    async def resume_lease(self, spec: Mapping[str, Any], checkpoint_ref: str) -> LeaseHandle:
        self._seq += 1
        nested = bool(spec.get("nested"))
        backend = "smolvm" if nested else "gvisor"
        worker_id = str(spec.get("preferred_worker_id") or ("taichi" if nested else "talos-gvisor-warm-2"))
        self.resumes.append({"spec": dict(spec), "checkpoint_ref": checkpoint_ref})
        return LeaseHandle(
            hatchet_run_id=f"hatchet-resume-{self._seq}",
            sandbox_id=f"sb-{backend}-resumed-{self._seq}",
            backend=backend,
            worker_id=worker_id,
            broker_url="",
            acp_session_id=str(spec.get("session_id") or ""),
            warm_pool=not nested,
        )

    async def stop_lease(self, session_id: str, hatchet_run_id: str, *, reason: str = "") -> CheckpointResult:
        self._seq += 1
        ref = f"ckpt-{session_id}-stop-{self._seq}"
        self.stops.append({"session_id": session_id, "run_id": hatchet_run_id, "reason": reason})
        return CheckpointResult(checkpoint_ref=ref, hibernated=False, bytes_synced=1024)


class FakeACPGateway:
    """Fake acp-gateway serving /v1/providers and /v1/auth/providers/{p}/{connect,revoke}."""

    def __init__(self) -> None:
        self.requests: list[dict[str, Any]] = []
        self.connected: dict[tuple[str, str], dict[str, Any]] = {}

    def handler(self, request: httpx.Request) -> httpx.Response:
        principal = request.headers.get("x-ortus-principal", "")
        groups = [g.strip() for g in request.headers.get("x-ortus-groups", "").split(",") if g.strip()]
        session_mode = request.headers.get("x-ortus-session-mode", "")
        self.requests.append(
            {
                "method": request.method,
                "path": request.url.path,
                "principal": principal,
                "groups": groups,
                "session_mode": session_mode,
            }
        )
        if request.url.path == "/v1/providers" and request.method == "GET":
            entries = [
                {
                    "id": "anthropic",
                    "adapter": "pi-http",
                    "driver": "anthropic",
                    "scope": "org",
                    "billing_mode": "api",
                    "models": ["claude-sonnet-4-5", "claude-opus-4-6"],
                    "available": True,
                }
            ]
            providers: dict[str, list[str]] = {"anthropic": ["claude-sonnet-4-5", "claude-opus-4-6"]}
            if (principal, "claude-sub") in self.connected:
                entries.append(
                    {
                        "id": "claude-sub",
                        "adapter": "acp-sub",
                        "driver": "claude",
                        "scope": "personal",
                        "billing_mode": "subscription",
                        "models": ["claude-opus-4-6"],
                        "available": True,
                        "credential_owner": principal,
                    }
                )
                providers["claude-sub"] = ["claude-opus-4-6"]
            return httpx.Response(
                200,
                json={
                    "principal": principal,
                    "session_mode": session_mode,
                    "providers": providers,
                    "entries": entries,
                },
            )
        if request.url.path.startswith("/v1/auth/providers/") and request.method == "POST":
            body = json.loads(request.content.decode()) if request.content else {}
            parts = request.url.path.strip("/").split("/")
            prov = parts[3]
            action = parts[4]
            if action == "connect":
                self.connected[(principal, prov)] = body
                return httpx.Response(200, json={"status": "connected", "provider": prov, "account": body.get("account", "me")})
            if action == "revoke":
                self.connected.pop((principal, prov), None)
                return httpx.Response(200, json={"status": "revoked", "provider": prov})
        return httpx.Response(404)

    def client(self) -> ACPGatewayClient:
        return ACPGatewayClient("http://acp-gateway.test", "gw-token", transport=httpx.MockTransport(self.handler))


@pytest.fixture
def env_bundle(store, tmp_path):
    store.plan([])
    now = [time.time()]
    provider = FakeAuthentikOIDC()
    hatchet = FakeHatchetClient()
    gateway = FakeACPGateway()
    otlp_spans: list[dict[str, Any]] = []
    otlp_exporter = OTLPInteractiveExporter(sink=otlp_spans, clock=lambda: now[0])

    # Load explicit workclasses.json + session_profiles to prove workclasses.json ∩ groups intersection.
    wc_file = tmp_path / "workclasses.json"
    wc_file.write_text(
        json.dumps(
            {
                "workclasses": [
                    {
                        "id": "autonomous-feature",
                        "scope": {
                            "repos": ["ortusnova/demo", "ortusnova/agentic-orchestration"],
                            "protected_paths": [
                                "**/workclass*.json",
                                "control-plane/internal/workclass/**",
                                ".github/workflows/**",
                                "**/nono/**",
                            ],
                        },
                        "budget": {"max_usd": 15.0},
                    }
                ]
            }
        ),
        encoding="utf-8",
    )
    prof_file = tmp_path / "session_profiles.yaml"
    prof_file.write_text(
        """
session_profiles:
  standard:
    workclass: autonomous-feature
    allowed_groups: [eng, plan-approvers]
    allowed_schemes: [git, scratch, files]
    allowed_modes: [ro, rw]
    allow_nested: false
    default_nested: false
    allowed_external_scopes: [git:read, git:push, mcp:org-context]
    group_external_scopes:
      eng: [git:read, mcp:org-context]
      plan-approvers: [git:read, git:push, mcp:org-context]
    idle_timeout_seconds: 120
  nested:
    workclass: autonomous-feature
    allowed_groups: [plan-approvers]
    allowed_schemes: [git, scratch]
    allowed_modes: [ro, rw]
    allow_nested: true
    default_nested: true
    allowed_external_scopes: [git:read, git:push]
    group_external_scopes:
      plan-approvers: [git:read, git:push]
    idle_timeout_seconds: 120
""",
        encoding="utf-8",
    )

    cfg = make_config(
        store.root,
        password_hash="",
        oidc_issuer=ISSUER,
        oidc_client_id=CLIENT_ID,
        oidc_client_secret=CLIENT_SECRET,
        oidc_redirect_url=REDIRECT,
        oidc_planner_group="eng",
        oidc_approver_group="plan-approvers",
        workclasses_file=wc_file,
        session_profiles_file=prof_file,
    )
    oidc_client = OIDCClient(ISSUER, CLIENT_ID, CLIENT_SECRET, REDIRECT, transport=provider.transport(), now=lambda: now[0])
    app = create_app(
        cfg,
        oidc=oidc_client,
        hatchet=hatchet,
        acp_gateway=gateway.client(),
        otlp=otlp_exporter,
        clock=lambda: now[0],
    )
    yield {
        "app": app,
        "now": now,
        "provider": provider,
        "hatchet": hatchet,
        "gateway": gateway,
        "otlp_spans": otlp_spans,
    }
    app.state.execution_store.close()
    app.state.ao_store.close()
    app.state.projects.registry.close()


def _otlp_has_interactive_mode(spans: list[dict[str, Any]]) -> bool:
    for payload in spans:
        for rs in payload.get("resourceSpans", []):
            for ss in rs.get("scopeSpans", []):
                for sp in ss.get("spans", []):
                    for attr in sp.get("attributes", []):
                        if attr.get("key") == "session.mode" and attr.get("value", {}).get("stringValue") == SESSION_MODE_INTERACTIVE:
                            return True
    return False


# ---------------------------------------------------------------------------
# 1. Capability minting & fail-closed enforcement (workclasses.json ∩ groups)
# ---------------------------------------------------------------------------


def test_capability_minting_intersects_workclasses_and_authentik_groups(env_bundle):
    app = env_bundle["app"]
    provider = env_bundle["provider"]
    hatchet = env_bundle["hatchet"]
    client = TestClient(app)

    # Unauthenticated request fails closed (401)
    assert client.post("/api/v1/sessions", json={"profile": "standard", "workspace_uri": "scratch://s1"}).status_code == 401

    # Planner-only user (eng only, NOT plan-approvers) gets git:read & mcp:org-context, NOT git:push
    eng_tok = provider.issue_jwt(sub="bob", username="bob", groups=["eng"])
    eng_headers = {"Authorization": f"Bearer {eng_tok}"}

    # Requesting unapproved scope fails closed
    denied_scope = client.post(
        "/api/v1/sessions",
        headers=eng_headers,
        json={"profile": "standard", "workspace_uri": "scratch://bob-exp", "requested_scopes": ["git:push"]},
    )
    assert denied_scope.status_code == 403
    assert denied_scope.json()["error"]["code"] == "external_scope_denied"

    # Requesting nested profile without plan-approvers group fails closed
    denied_nested_group = client.post(
        "/api/v1/sessions",
        headers=eng_headers,
        json={"profile": "nested", "workspace_uri": "scratch://bob-nested"},
    )
    assert denied_nested_group.status_code == 403
    assert denied_nested_group.json()["error"]["code"] == "profile_group_required"

    # Requesting nested=true on standard profile fails closed
    denied_nested_flag = client.post(
        "/api/v1/sessions",
        headers=eng_headers,
        json={"profile": "standard", "workspace_uri": "scratch://bob-exp", "nested": True},
    )
    assert denied_nested_flag.status_code == 403
    assert denied_nested_flag.json()["error"]["code"] == "nested_forbidden"

    # Requesting git repo outside workclasses.json scope.repos fails closed
    denied_repo = client.post(
        "/api/v1/sessions",
        headers=eng_headers,
        json={"profile": "standard", "workspace_uri": "git://github.com/evil/other-repo@main"},
    )
    assert denied_repo.status_code == 403
    assert denied_repo.json()["error"]["code"] == "repo_not_allowed"

    # Valid standard session -> gVisor warm pool, auto-allows /workspace, denies protected_paths & external scopes
    created = client.post(
        "/api/v1/sessions",
        headers=eng_headers,
        json={"profile": "standard", "workspace_uri": "git://github.com/ortusnova/demo@main"},
    )
    assert created.status_code == 201, created.text
    body = created.json()
    sess = body["session"]
    grant = body["capability_grant"]
    assert sess["backend"] == "gvisor"
    assert sess["nested"] is False
    assert grant["external_scopes"] == ["git:read", "mcp:org-context"]
    assert ".github/workflows/**" in grant["protected_paths"]
    assert "**/nono/**" in grant["protected_paths"]
    assert hatchet.starts[-1]["nested"] is False

    # Verify policy evaluation: /workspace auto-allowed, protected_paths & unapproved scopes fail closed
    ok_ws, _ = evaluate_capability_action(grant, tool="write_file", path="/workspace/src/app.py")
    assert ok_ws is True

    ok_wf, reason_wf = evaluate_capability_action(grant, tool="write_file", path="/workspace/.github/workflows/ci.yml")
    assert ok_wf is False and "protected_paths" in reason_wf

    ok_nono, _ = evaluate_capability_action(grant, tool="write_file", path="/workspace/control-plane/nono/egress-profile.json")
    assert ok_nono is False

    ok_ext, _ = evaluate_capability_action(grant, tool="deploy", external_scope="prod:deploy")
    assert ok_ext is False

    # Approver creates nested session -> routed to taichi smolvm
    approver_tok = provider.issue_jwt(sub="ana", username="ana", groups=["eng", "plan-approvers"])
    approver_headers = {"Authorization": f"Bearer {approver_tok}"}
    nested_resp = client.post(
        "/api/v1/sessions",
        headers=approver_headers,
        json={"profile": "nested", "workspace_uri": "scratch://taichi-vm"},
    )
    assert nested_resp.status_code == 201, nested_resp.text
    assert nested_resp.json()["session"]["backend"] == "smolvm"
    assert nested_resp.json()["session"]["worker_id"] == "taichi"
    assert nested_resp.json()["session"]["nested"] is True
    assert hatchet.starts[-1]["nested"] is True

    # Cross-user isolation: bob cannot view ana's session
    ana_sid = nested_resp.json()["session"]["id"]
    assert client.get(f"/api/v1/sessions/{ana_sid}", headers=eng_headers).status_code == 403

    # Non-approver cannot self-grant protected path or extra scope
    bob_sid = sess["id"]
    assert (
        client.post(
            f"/api/v1/sessions/{bob_sid}/grant",
            headers=eng_headers,
            json={"grant_kind": "scope", "target": "prod:deploy", "ttl_seconds": 300},
        ).status_code
        == 403
    )

    # Approver grants temporary scope exception -> audited and immediately honored
    grant_resp = client.post(
        f"/api/v1/sessions/{bob_sid}/grant",
        headers=approver_headers,
        json={"grant_kind": "scope", "target": "prod:deploy", "ttl_seconds": 300, "reason": "canary check"},
    )
    assert grant_resp.status_code == 201
    active_grants = grant_resp.json()["active_grants"]
    ok_after, _ = evaluate_capability_action(
        grant,
        tool="deploy",
        external_scope="prod:deploy",
        explicit_grants=active_grants,
        now=env_bundle["now"][0],
    )
    assert ok_after is True


# ---------------------------------------------------------------------------
# 2. Full REST lifecycle, /api/v1/models, SSE /events & /commands, OTLP traces
# ---------------------------------------------------------------------------


def test_rest_lifecycle_models_sse_commands_and_hibernation_resume(env_bundle):
    app = env_bundle["app"]
    provider = env_bundle["provider"]
    gateway = env_bundle["gateway"]
    otlp_spans = env_bundle["otlp_spans"]
    now = env_bundle["now"]
    client = TestClient(app)

    tok = provider.issue_jwt(sub="ana", username="ana", groups=["eng", "plan-approvers"])
    headers = {"Authorization": f"Bearer {tok}"}

    # GET /api/v1/models proxies to acp-gateway /v1/providers with principal + interactive mode
    models_resp = client.get("/api/v1/models", headers=headers)
    assert models_resp.status_code == 200
    models_doc = models_resp.json()
    assert models_doc["principal"] == "user:ana"
    assert models_doc["session_mode"] == "interactive"
    assert "anthropic" in models_doc["providers"]
    assert gateway.requests[-1]["principal"] == "user:ana"
    assert gateway.requests[-1]["session_mode"] == "interactive"

    # Create session
    r_create = client.post(
        "/api/v1/sessions",
        headers=headers,
        json={"profile": "standard", "workspace_uri": "scratch://lifecycle", "idle_timeout_seconds": 60},
    )
    assert r_create.status_code == 201
    sid = r_create.json()["session"]["id"]

    # List & Get
    assert len(client.get("/api/v1/sessions", headers=headers).json()["sessions"]) == 1
    assert client.get(f"/api/v1/sessions/{sid}", headers=headers).json()["session"]["status"] == "running"

    # Human-first acp-broker POST /commands (prompt, steer, state, permit)
    r_state = client.post(f"/api/v1/sessions/{sid}/commands", headers=headers, json={"op": "state"})
    assert r_state.status_code == 200
    assert r_state.json()["floor"] == "human"
    assert r_state.json()["sessionMode"] == "interactive"

    r_prompt = client.post(
        f"/api/v1/sessions/{sid}/commands",
        headers=headers,
        json={
            "op": "prompt",
            "text": "edit workspace file",
            "tool_requests": [{"tool": "write_file", "path": "/workspace/hello.py"}],
        },
    )
    assert r_prompt.status_code == 200
    assert r_prompt.json()["result"]["stopReason"] == "end_turn"

    # SSE /events replays events with sequence IDs
    r_sse = client.get(f"/api/v1/sessions/{sid}/events?follow=false", headers=headers)
    assert r_sse.status_code == 200
    assert "text/event-stream" in r_sse.headers["content-type"]
    assert "event: state" in r_sse.text
    assert "event: result" in r_sse.text

    # Explicit checkpoint + hibernate
    r_ckpt = client.post(f"/api/v1/sessions/{sid}/checkpoint", headers=headers, json={"hibernate": True})
    assert r_ckpt.status_code == 200
    assert r_ckpt.json()["hibernated"] is True
    assert r_ckpt.json()["session"]["status"] == "hibernated"

    # Next prompt transparently auto-resumes the hibernated session!
    r_prompt2 = client.post(
        f"/api/v1/sessions/{sid}/commands",
        headers=headers,
        json={"op": "prompt", "text": "continue after hibernation"},
    )
    assert r_prompt2.status_code == 200
    assert r_prompt2.json()["result"]["resumed"] is True
    assert client.get(f"/api/v1/sessions/{sid}", headers=headers).json()["session"]["status"] == "running"

    # Idle timer hibernation via reap_idle_sessions()
    now[0] += 120.0
    hibernated = asyncio.run(app.state.interactive_sessions.reap_idle_sessions())
    assert len(hibernated) == 1 and hibernated[0]["status"] == "hibernated"

    # Stop & Delete
    r_stop = client.post(f"/api/v1/sessions/{sid}/stop", headers=headers, json={"reason": "finished"})
    assert r_stop.status_code == 200
    assert r_stop.json()["session"]["status"] == "stopped"

    r_del = client.delete(f"/api/v1/sessions/{sid}", headers=headers)
    assert r_del.status_code == 200 and r_del.json()["deleted"] is True
    assert client.get(f"/api/v1/sessions/{sid}", headers=headers).status_code == 404

    # OTLP traces exported with session.mode=interactive
    assert _otlp_has_interactive_mode(otlp_spans)


# ---------------------------------------------------------------------------
# 3. Standard ACP-over-WebSocket (/api/v1/acp)
# ---------------------------------------------------------------------------


def test_acp_websocket_full_protocol_hibernate_and_transparent_resume(env_bundle):
    app = env_bundle["app"]
    provider = env_bundle["provider"]
    now = env_bundle["now"]
    hatchet = env_bundle["hatchet"]
    otlp_spans = env_bundle["otlp_spans"]
    client = TestClient(app)

    # Unauthenticated WS connection fails closed (4401)
    with pytest.raises(WebSocketDisconnect) as exc_info:
        with client.websocket_connect("/api/v1/acp") as ws:
            ws.receive_text()
    assert exc_info.value.code == 4401

    tok = provider.issue_jwt(sub="ana", username="ana", groups=["eng", "plan-approvers"])
    ws_headers = {"Authorization": f"Bearer {tok}"}

    # 1. Thin client connects over WS, initializes, creates session, changes model, prompts, disconnects.
    with client.websocket_connect("/api/v1/acp", headers=ws_headers) as ws:
        ws.send_text(json.dumps({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {"protocolVersion": 1}}))
        init_res = json.loads(ws.receive_text())
        assert init_res["id"] == 1
        assert init_res["result"]["agentCapabilities"]["loadSession"] is True
        assert init_res["result"]["sessionMode"] == "interactive"

        ws.send_text(
            json.dumps(
                {
                    "jsonrpc": "2.0",
                    "id": 2,
                    "method": "session/new",
                    "params": {
                        "profile": "standard",
                        "workspaceUri": "git://github.com/ortusnova/demo@main",
                        "idleTimeoutSeconds": 60,
                    },
                }
            )
        )
        new_res = json.loads(ws.receive_text())
        sid = new_res["result"]["sessionId"]
        assert new_res["result"]["backend"] == "gvisor"

        ws.send_text(json.dumps({"jsonrpc": "2.0", "id": 3, "method": "session/list", "params": {}}))
        list_res = json.loads(ws.receive_text())
        assert [s["sessionId"] for s in list_res["result"]["sessions"]] == [sid]

        ws.send_text(
            json.dumps(
                {
                    "jsonrpc": "2.0",
                    "id": 4,
                    "method": "session/set_config_option",
                    "params": {"sessionId": sid, "configId": "model", "value": "anthropic/claude-opus-4-6"},
                }
            )
        )
        cfg_res = json.loads(ws.receive_text())
        model_opt = [o for o in cfg_res["result"]["configOptions"] if o["id"] == "model"][0]
        assert model_opt["currentValue"] == "anthropic/claude-opus-4-6"

        # Prompt with protected_path tool call fails closed!
        ws.send_text(
            json.dumps(
                {
                    "jsonrpc": "2.0",
                    "id": 5,
                    "method": "session/prompt",
                    "params": {
                        "sessionId": sid,
                        "prompt": [{"type": "text", "text": "modify workflow"}],
                        "toolRequests": [{"tool": "edit_file", "path": "/workspace/.github/workflows/deploy.yml"}],
                    },
                }
            )
        )
        upd_deny = json.loads(ws.receive_text())
        assert upd_deny["method"] == "session/update"
        prompt_deny = json.loads(ws.receive_text())
        assert prompt_deny["id"] == 5
        assert prompt_deny["result"]["stopReason"] == "refusal"
        assert len(prompt_deny["result"]["denied"]) == 1

        # Prompt with /workspace tool call auto-allows!
        ws.send_text(
            json.dumps(
                {
                    "jsonrpc": "2.0",
                    "id": 6,
                    "method": "session/prompt",
                    "params": {
                        "sessionId": sid,
                        "prompt": [{"type": "text", "text": "implement feature"}],
                        "toolRequests": [{"tool": "edit_file", "path": "/workspace/src/main.py"}],
                    },
                }
            )
        )
        m1 = json.loads(ws.receive_text())
        m2 = json.loads(ws.receive_text())
        m3 = json.loads(ws.receive_text())
        assert m1["method"] == "session/update"
        assert m2["method"] == "session/update"
        assert m3["id"] == 6 and m3["result"]["stopReason"] == "end_turn"

        # session/cancel succeeds cleanly
        ws.send_text(json.dumps({"jsonrpc": "2.0", "id": 7, "method": "session/cancel", "params": {"sessionId": sid}}))
        cancel_res = json.loads(ws.receive_text())
        assert cancel_res["id"] == 7 and cancel_res["result"]["cancelled"] is True

    # 2. Client disconnected; session remains durable until idle -> hibernate!
    assert client.get(f"/api/v1/sessions/{sid}", headers=ws_headers).json()["session"]["status"] == "running"
    now[0] += 90.0
    hibernated = asyncio.run(app.state.interactive_sessions.reap_idle_sessions())
    assert len(hibernated) == 1
    assert client.get(f"/api/v1/sessions/{sid}", headers=ws_headers).json()["session"]["status"] == "hibernated"

    # 3. Thin client reconnects and sends session/prompt -> transparent auto-resume!
    with client.websocket_connect("/api/v1/acp", headers=ws_headers) as ws:
        ws.send_text(
            json.dumps(
                {
                    "jsonrpc": "2.0",
                    "id": 8,
                    "method": "session/prompt",
                    "params": {"sessionId": sid, "prompt": [{"type": "text", "text": "resume seamlessly"}]},
                }
            )
        )
        upd = json.loads(ws.receive_text())
        assert upd["method"] == "session/update"
        resumed_prompt = json.loads(ws.receive_text())
        assert resumed_prompt["id"] == 8
        assert resumed_prompt["result"]["resumed"] is True
        assert resumed_prompt["result"]["stopReason"] == "end_turn"
        assert len(hatchet.resumes) == 1

        # session/load replays history updates cleanly
        ws.send_text(json.dumps({"jsonrpc": "2.0", "id": 9, "method": "session/load", "params": {"sessionId": sid}}))
        frames: list[dict[str, Any]] = []
        while True:
            frame = json.loads(ws.receive_text())
            frames.append(frame)
            if frame.get("id") == 9:
                break
        assert any(f.get("method") == "session/update" for f in frames)
        assert frames[-1]["result"]["sessionId"] == sid
        assert frames[-1]["result"]["status"] == "running"

    assert _otlp_has_interactive_mode(otlp_spans)


# ---------------------------------------------------------------------------
# 4. Thin CLI: ao login (PKCE & Device Flow), ao session, ao auth, ao acp-proxy
# ---------------------------------------------------------------------------


def test_ao_cli_login_session_auth_and_acp_proxy_leave_local_sessions_untouched(env_bundle, tmp_path):
    app = env_bundle["app"]
    provider = env_bundle["provider"]
    gateway = env_bundle["gateway"]

    # Create sentinel local workstation configs to assert ao NEVER modifies them.
    fake_home = tmp_path / "home"
    local_opencode = fake_home / ".config" / "opencode" / "session.json"
    local_opencode.parent.mkdir(parents=True)
    local_opencode.write_text('{"mode":"local-air","untouched":true}\n', encoding="utf-8")

    creds_pkce = tmp_path / "xdg" / "ao" / "pkce-creds.json"
    creds_device = tmp_path / "xdg" / "ao" / "device-creds.json"

    async def _pkce_cb(url: str) -> tuple[str, str]:
        return provider.authorize_pkce(url, sub="ana", groups=["eng", "plan-approvers"])

    # 1. ao login (PKCE flow)
    out, err = io.StringIO(), io.StringIO()
    rc = asyncio.run(
        run_async(
            [
                "--credentials-file",
                str(creds_pkce),
                "--json",
                "login",
                "--issuer",
                ISSUER,
                "--client-id",
                CLIENT_ID,
                "--flow",
                "pkce",
            ],
            env={"HOME": str(fake_home)},
            oidc_transport=provider.transport(),
            authorize_callback=_pkce_cb,
            stdout=out,
            stderr=err,
        )
    )
    assert rc == EXIT_OK, err.getvalue()
    login_doc = json.loads(out.getvalue())
    assert login_doc["signed_in"] is True and login_doc["flow"] == "pkce" and login_doc["username"] == "ana"
    assert stat.S_IMODE(creds_pkce.stat().st_mode) == 0o600

    # 2. ao login --device (RFC 8628 Device Flow)
    out2, err2 = io.StringIO(), io.StringIO()

    async def _fast_sleep(_sec: float) -> None:
        return None

    rc2 = asyncio.run(
        run_async(
            [
                "--credentials-file",
                str(creds_device),
                "--json",
                "login",
                "--issuer",
                ISSUER,
                "--client-id",
                CLIENT_ID,
                "--device",
            ],
            env={"HOME": str(fake_home)},
            oidc_transport=provider.transport(),
            poll_sleep=_fast_sleep,
            stdout=out2,
            stderr=err2,
        )
    )
    assert rc2 == EXIT_OK, err2.getvalue()
    dev_doc = json.loads(out2.getvalue())
    assert dev_doc["signed_in"] is True and dev_doc["flow"] == "device"
    assert "ABCD-1234" in err2.getvalue()

    # 3. ao auth connect / status / revoke + ao session create / list / checkpoint / stop / models
    # Using ASGI transport wired directly to the FastAPI app + credentials saved by ao login!
    asgi_transport = httpx.ASGITransport(app=app)
    cli_env = {
        "HOME": str(fake_home),
        "AO_CONTROL_PLANE_URL": "http://testserver",
        "AO_CREDENTIALS_FILE": str(creds_pkce),
    }

    async def _run_ao(*argv: str) -> tuple[int, str, str]:
        o, e = io.StringIO(), io.StringIO()
        code = await run_async(list(argv), env=cli_env, transport=asgi_transport, stdout=o, stderr=e)
        return code, o.getvalue(), e.getvalue()

    rc, o, e = asyncio.run(_run_ao("--json", "auth", "connect", "claude-sub", "--credential", "sk-personal-123", "--account", "ana-pro"))
    assert rc == EXIT_OK, e
    assert json.loads(o)["connection"]["status"] == "connected"
    assert ("user:ana", "claude-sub") in gateway.connected

    # Models catalog now includes connected personal claude-sub provider!
    rc, o, e = asyncio.run(_run_ao("--json", "session", "models"))
    assert rc == EXIT_OK, e
    assert "claude-sub" in json.loads(o)["providers"]

    rc, o, e = asyncio.run(_run_ao("--json", "auth", "revoke", "claude-sub"))
    assert rc == EXIT_OK, e
    assert json.loads(o)["revoked"] is True
    assert ("user:ana", "claude-sub") not in gateway.connected

    rc, o, e = asyncio.run(
        _run_ao(
            "--json",
            "session",
            "create",
            "--profile",
            "standard",
            "--workspace",
            "scratch://cli-test",
            "--idle-timeout",
            "300",
        )
    )
    assert rc == EXIT_OK, e
    sid = json.loads(o)["session"]["id"]

    rc, o, e = asyncio.run(_run_ao("--json", "session", "list"))
    assert rc == EXIT_OK, e
    assert [s["id"] for s in json.loads(o)["sessions"]] == [sid]

    rc, o, e = asyncio.run(_run_ao("--json", "session", "checkpoint", sid, "--hibernate"))
    assert rc == EXIT_OK, e
    assert json.loads(o)["hibernated"] is True

    rc, o, e = asyncio.run(_run_ao("--json", "session", "grant", sid, "--kind", "scope", "--target", "egress:npm", "--reason", "install"))
    assert rc == EXIT_OK, e
    assert json.loads(o)["grant"]["target"] == "egress:npm"

    rc, o, e = asyncio.run(_run_ao("--json", "session", "stop", sid))
    assert rc == EXIT_OK, e
    assert json.loads(o)["session"]["status"] == "stopped"

    # 4. ao acp-proxy stdio-to-WebSocket shim wired to FastAPI /api/v1/acp!
    assert derive_acp_ws_url("https://workbench.example") == "wss://workbench.example/api/v1/acp"

    test_client = TestClient(app)

    class _TestClientWSBridge:
        def __init__(self, ws_url: str, headers: Mapping[str, str]) -> None:
            path = urlparse(ws_url).path or "/api/v1/acp"
            self._cm = test_client.websocket_connect(path, headers=dict(headers))
            self._ws = self._cm.__enter__()

        async def send_text(self, text: str) -> None:
            self._ws.send_text(text)

        async def recv_text(self) -> str | None:
            try:
                return await asyncio.to_thread(self._ws.receive_text)
            except Exception:
                return None

        async def close(self) -> None:
            try:
                self._cm.__exit__(None, None, None)
            except Exception:
                pass

    async def _ws_factory(url: str, hdrs: Mapping[str, str]):
        assert hdrs.get("Authorization", "").startswith("Bearer ")
        return _TestClientWSBridge(url, hdrs)

    proxy_stdin = io.StringIO(
        json.dumps({"jsonrpc": "2.0", "id": 10, "method": "initialize", "params": {"protocolVersion": 1}})
        + "\n"
        + json.dumps(
            {
                "jsonrpc": "2.0",
                "id": 11,
                "method": "session/new",
                "params": {"profile": "standard", "workspaceUri": "scratch://proxy-ws"},
            }
        )
        + "\n"
    )
    proxy_out, proxy_err = io.StringIO(), io.StringIO()
    rc = asyncio.run(
        run_async(
            ["acp-proxy"],
            env=cli_env,
            ws_factory=_ws_factory,
            stdin=proxy_stdin,
            stdout=proxy_out,
            stderr=proxy_err,
        )
    )
    assert rc == EXIT_OK, proxy_err.getvalue()
    lines = [json.loads(ln) for ln in proxy_out.getvalue().splitlines() if ln.strip()]
    ids = {m["id"]: m for m in lines if "id" in m}
    assert 10 in ids and ids[10]["result"]["sessionMode"] == "interactive"
    assert 11 in ids and ids[11]["result"]["backend"] == "gvisor"

    # 5. Direct local workstation session file remained completely untouched!
    assert local_opencode.read_text(encoding="utf-8") == '{"mode":"local-air","untouched":true}\n'


def test_simple_websocket_client_rfc6455_roundtrip():
    """Verify the pure-Python RFC 6455 WebSocket client performs handshake, masked send, ping/pong, and recv."""
    import base64
    import hashlib
    import struct

    async def _run() -> str:
        async def _handle(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
            sec_key = ""
            while True:
                line = await reader.readline()
                if line in (b"\r\n", b"\n", b""):
                    break
                if line.lower().startswith(b"sec-websocket-key:"):
                    sec_key = line.decode().split(":", 1)[1].strip()
            accept = base64.b64encode(
                hashlib.sha1((sec_key + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11").encode()).digest()
            ).decode()
            writer.write(
                (
                    "HTTP/1.1 101 Switching Protocols\r\n"
                    "Upgrade: websocket\r\n"
                    "Connection: Upgrade\r\n"
                    f"Sec-WebSocket-Accept: {accept}\r\n\r\n"
                ).encode()
            )
            await writer.drain()

            # Read client's masked text frame
            head = await reader.readexactly(2)
            length = head[1] & 0x7F
            mask = await reader.readexactly(4)
            payload = await reader.readexactly(length)
            unmasked = bytes(b ^ mask[i % 4] for i, b in enumerate(payload))

            # Send ping first, then echo text frame back
            writer.write(bytes([0x89, 2]) + b"hi")
            await writer.drain()
            # Read client's pong
            phead = await reader.readexactly(2)
            plen = phead[1] & 0x7F
            _ = await reader.readexactly(4 + plen)

            reply = b"echo:" + unmasked
            writer.write(bytes([0x81, len(reply)]) + reply)
            await writer.drain()
            writer.close()
            await writer.wait_closed()

        srv = await asyncio.start_server(_handle, "127.0.0.1", 0)
        port = srv.sockets[0].getsockname()[1]
        async with srv:
            ws = await SimpleWebSocketClient.connect(f"ws://127.0.0.1:{port}/api/v1/acp", headers={"Authorization": "Bearer test"})
            await ws.send_text('{"jsonrpc":"2.0","id":1}')
            got = await ws.recv_text()
            await ws.close()
            assert got is not None
            return got

    assert asyncio.run(_run()) == 'echo:{"jsonrpc":"2.0","id":1}'


def test_acp_websocket_cancels_in_flight_prompt_concurrently(store, tmp_path):
    """Sending session/cancel over the same WS cancels an actively running session/prompt."""
    store.plan([])
    now = [time.time()]
    provider = FakeAuthentikOIDC()
    hatchet = FakeHatchetClient()
    started = asyncio.Event()
    never_finishes = asyncio.Event()

    async def _blocking_runner(sess, text, emit_update):
        started.set()
        await emit_update({"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": "working..."}})
        await never_finishes.wait()
        return {"stopReason": "end_turn"}

    cfg = make_config(
        store.root,
        password_hash="",
        oidc_issuer=ISSUER,
        oidc_client_id=CLIENT_ID,
        oidc_client_secret=CLIENT_SECRET,
        oidc_redirect_url=REDIRECT,
        oidc_planner_group="eng",
        oidc_approver_group="plan-approvers",
    )
    oidc_client = OIDCClient(ISSUER, CLIENT_ID, CLIENT_SECRET, REDIRECT, transport=provider.transport(), now=lambda: now[0])
    app = create_app(
        cfg,
        oidc=oidc_client,
        hatchet=hatchet,
        interactive_prompt_runner=_blocking_runner,
        clock=lambda: now[0],
    )
    try:
        client = TestClient(app)
        tok = provider.issue_jwt(sub="ana", username="ana", groups=["eng", "plan-approvers"])
        ws_headers = {"Authorization": f"Bearer {tok}"}

        with client.websocket_connect("/api/v1/acp", headers=ws_headers) as ws:
            ws.send_text(
                json.dumps(
                    {
                        "jsonrpc": "2.0",
                        "id": 1,
                        "method": "session/new",
                        "params": {"profile": "standard", "workspaceUri": "scratch://cancel-ws"},
                    }
                )
            )
            sid = json.loads(ws.receive_text())["result"]["sessionId"]

            # Start a blocking prompt; wait for its initial update frame, then send session/cancel on the same WS.
            ws.send_text(
                json.dumps(
                    {
                        "jsonrpc": "2.0",
                        "id": 2,
                        "method": "session/prompt",
                        "params": {"sessionId": sid, "prompt": [{"type": "text", "text": "long task"}]},
                    }
                )
            )
            first_upd = json.loads(ws.receive_text())
            assert first_upd["method"] == "session/update"

            ws.send_text(json.dumps({"jsonrpc": "2.0", "id": 3, "method": "session/cancel", "params": {"sessionId": sid}}))

            responses: dict[int, dict[str, Any]] = {}
            while 2 not in responses or 3 not in responses:
                frame = json.loads(ws.receive_text())
                if "id" in frame:
                    responses[frame["id"]] = frame

            assert responses[3]["result"]["cancelled"] is True
            assert responses[2]["result"]["stopReason"] == "cancelled"
    finally:
        app.state.execution_store.close()
        app.state.ao_store.close()
        app.state.projects.registry.close()


def test_workclasses_overlay_add_protected_paths_and_duplicate_lease_cleanup(store, tmp_path):
    """Overlay add_protected_paths is enforced, empty gateway catalog fails closed, and duplicate session cleans up lease."""
    store.plan([])
    now = [time.time()]
    provider = FakeAuthentikOIDC()
    hatchet = FakeHatchetClient()

    wc_file = tmp_path / "workclasses-overlay.json"
    wc_file.write_text(
        json.dumps(
            {
                "workclasses": {
                    "autonomous-feature": {
                        "scope": {"add_protected_paths": ["deploy/secrets/**"]},
                    }
                }
            }
        ),
        encoding="utf-8",
    )

    def _empty_gw(_req: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json={"providers": {}, "entries": []})

    empty_gateway = ACPGatewayClient("http://acp-gateway.test", "gw-token", transport=httpx.MockTransport(_empty_gw))
    cfg = make_config(
        store.root,
        password_hash="",
        oidc_issuer=ISSUER,
        oidc_client_id=CLIENT_ID,
        oidc_client_secret=CLIENT_SECRET,
        oidc_redirect_url=REDIRECT,
        oidc_planner_group="eng",
        oidc_approver_group="plan-approvers",
        workclasses_file=wc_file,
    )
    oidc_client = OIDCClient(ISSUER, CLIENT_ID, CLIENT_SECRET, REDIRECT, transport=provider.transport(), now=lambda: now[0])
    app = create_app(cfg, oidc=oidc_client, hatchet=hatchet, acp_gateway=empty_gateway, clock=lambda: now[0])
    try:
        client = TestClient(app)
        tok = provider.issue_jwt(sub="ana", username="ana", groups=["eng", "plan-approvers"])
        headers = {"Authorization": f"Bearer {tok}"}

        r1 = client.post(
            "/api/v1/sessions",
            headers=headers,
            json={"session_id": "dup-sess", "profile": "standard", "workspace_uri": "scratch://overlay"},
        )
        assert r1.status_code == 201
        grant = r1.json()["capability_grant"]
        assert "deploy/secrets/**" in grant["protected_paths"]
        assert ".github/workflows/**" in grant["protected_paths"]
        ok_secret, _ = evaluate_capability_action(grant, tool="write_file", path="/workspace/deploy/secrets/prod.env")
        assert ok_secret is False

        # Duplicate session_id returns 409 and stops the leaked Hatchet lease.
        r2 = client.post(
            "/api/v1/sessions",
            headers=headers,
            json={"session_id": "dup-sess", "profile": "standard", "workspace_uri": "scratch://overlay"},
        )
        assert r2.status_code == 409
        assert len(hatchet.stops) == 1
        assert hatchet.stops[0]["reason"] == "create_failed"

        # Switching model when acp-gateway returns 0 entitled models fails closed (403).
        with client.websocket_connect("/api/v1/acp", headers=headers) as ws:
            ws.send_text(
                json.dumps(
                    {
                        "jsonrpc": "2.0",
                        "id": 99,
                        "method": "session/set_config_option",
                        "params": {"sessionId": "dup-sess", "configId": "model", "value": "anthropic/claude-opus-4-6"},
                    }
                )
            )
            err_frame = json.loads(ws.receive_text())
            assert err_frame["id"] == 99
            assert err_frame["error"]["code"] == -32003
    finally:
        app.state.execution_store.close()
        app.state.ao_store.close()
        app.state.projects.registry.close()
