"""Workbench proxy routes for cp-egress LLM spend inspection and budget overrides."""

from __future__ import annotations

import json

import httpx
from fastapi.testclient import TestClient

from tests.workbench.conftest import P, SORTIE_TOKEN, make_config, sign_in
from tests.workbench.fake_oidc import CLIENT_ID, CLIENT_SECRET, ISSUER, REDIRECT, FakeProvider
from tests.workbench.fake_sortie import FakeSortie
from tests.workbench.test_identity import sign_in_oidc
from workbench.app import create_app
from workbench.config import Config
from workbench.egress import EgressClient
from workbench.oidc import OIDCClient


def _fake_egress_client(expected_token: str = SORTIE_TOKEN) -> tuple[EgressClient, list[dict]]:
    calls: list[dict] = []
    state = {
        "pricing_version": "builtin-2026-01",
        "jobs": {
            "T-1": {
                "id": "T-1",
                "scope": "job",
                "workstream_id": "ws-alpha",
                "input_tokens": 50000,
                "output_tokens": 10000,
                "cache_read_tokens": 0,
                "cache_write_tokens": 0,
                "total_tokens": 60000,
                "cost_usd": 2.50,
                "requests": 4,
                "limit_usd": 2.00,
                "limit_tokens": 0,
                "override_usd": 0.0,
                "override_tokens": 0,
                "soft_warned": True,
                "runaway_locked": False,
                "blocked": True,
                "stop_reason": "quota_exceeded",
                "breaches": 1,
            }
        },
        "workstreams": {
            "ws-alpha": {
                "id": "ws-alpha",
                "scope": "workstream",
                "workstream_id": "ws-alpha",
                "input_tokens": 50000,
                "output_tokens": 10000,
                "cache_read_tokens": 0,
                "cache_write_tokens": 0,
                "total_tokens": 60000,
                "cost_usd": 2.50,
                "requests": 4,
                "limit_usd": 10.00,
                "limit_tokens": 0,
                "override_usd": 0.0,
                "override_tokens": 0,
                "soft_warned": False,
                "runaway_locked": False,
                "blocked": False,
                "stop_reason": "",
                "breaches": 0,
            }
        },
        "overrides": [],
    }

    def handler(request: httpx.Request) -> httpx.Response:
        if request.headers.get("Authorization") != f"Bearer {expected_token}":
            return httpx.Response(401, text="the control token is required")
        if request.method == "GET" and request.url.path == "/v1/usage":
            calls.append({"method": "GET", "path": request.url.path, "params": dict(request.url.params)})
            return httpx.Response(200, json=state)
        if request.method == "POST" and request.url.path == "/v1/budget-override":
            body = json.loads(request.content.decode())
            calls.append({"method": "POST", "path": request.url.path, "body": body})
            target_id = body.get("job") or body.get("workstream_id")
            scope = "job" if body.get("job") else "workstream"
            bucket = state["jobs"] if scope == "job" else state["workstreams"]
            sub = bucket[target_id]
            sub["override_usd"] += float(body.get("add_usd", 0.0))
            sub["limit_usd"] += float(body.get("add_usd", 0.0))
            if body.get("reset_runaway"):
                sub["runaway_locked"] = False
            if sub["cost_usd"] < sub["limit_usd"] and not sub["runaway_locked"]:
                sub["blocked"] = False
                sub["stop_reason"] = ""
            rec = {
                "scope": scope,
                "id": target_id,
                "add_usd": body.get("add_usd", 0.0),
                "operator": body["operator"],
                "reason": body["reason"],
                "at": "2026-12-08T00:00:00Z",
            }
            state["overrides"].append(rec)
            return httpx.Response(200, json={"subject": sub, "override": rec})
        return httpx.Response(404, text="not found")

    client = EgressClient("http://cp-egress.test", expected_token, transport=httpx.MockTransport(handler))
    return client, calls


def test_config_reads_egress_url_and_defaults_token_to_sortie_token(tmp_path):
    cfg = Config.from_env({
        "WORKBENCH_HOME": str(tmp_path),
        "WORKBENCH_SORTIE_URL": "http://sortie:7680",
        "WORKBENCH_SORTIE_TOKEN": "shared-control-token",
        "WORKBENCH_SECRET_KEY": "secret",
        "WORKBENCH_PASSWORD_HASH": "hash",
        "WORKBENCH_EGRESS_URL": "http://cp-egress:7691/",
    })
    assert cfg.egress_url == "http://cp-egress:7691"
    assert cfg.egress_token == "shared-control-token"


def test_unconfigured_egress_returns_graceful_response(store):
    store.plan([])
    app = create_app(make_config(store.root), sortie=FakeSortie().client())
    with TestClient(app) as client:
        sign_in(client)
        r = client.get(f"{P}/egress/usage")
        assert r.status_code == 200
        assert r.json() == {"configured": False, "jobs": {}, "workstreams": {}, "overrides": []}

        r2 = client.post(
            f"{P}/egress/budget-override",
            json={"job": "T-1", "add_usd": 5.0, "reason": "extend"},
        )
        assert r2.status_code == 501


def test_egress_usage_and_budget_override_proxy(store):
    store.plan([])
    egress, calls = _fake_egress_client()
    app = create_app(make_config(store.root), sortie=FakeSortie().client(), egress=egress)
    with TestClient(app) as client:
        # Unauthenticated requests are rejected with 401.
        assert client.get(f"{P}/egress/usage").status_code == 401
        assert client.post(f"{P}/egress/budget-override", json={"job": "T-1", "add_usd": 5, "reason": "x"}).status_code == 401

        sign_in(client)
        r = client.get(f"{P}/egress/usage")
        assert r.status_code == 200
        data = r.json()
        assert data["configured"] is True
        assert data["jobs"]["T-1"]["blocked"] is True
        assert data["jobs"]["T-1"]["stop_reason"] == "quota_exceeded"
        assert data["workstreams"]["ws-alpha"]["cost_usd"] == 2.50

        # Global endpoint works too.
        rg = client.get("/api/egress/usage", params={"job": "T-1"})
        assert rg.status_code == 200
        assert calls[-1]["params"] == {"job": "T-1"}

        # Validation rejects missing reason or missing scope.
        assert client.post(f"{P}/egress/budget-override", json={"job": "T-1", "add_usd": 5, "reason": ""}).status_code == 400
        assert client.post(f"{P}/egress/budget-override", json={"add_usd": 5, "reason": "x"}).status_code == 400
        assert client.post(f"{P}/egress/budget-override", json={"job": "T-1", "reason": "x"}).status_code == 400

        # Valid override unblocks T-1 and forwards operator identity server-side.
        ro = client.post(
            f"{P}/egress/budget-override",
            json={"job": "T-1", "add_usd": 5.0, "reason": "approved extension"},
        )
        assert ro.status_code == 200, ro.text
        res = ro.json()
        assert res["ok"] is True
        assert res["subject"]["blocked"] is False
        assert res["subject"]["limit_usd"] == 7.0
        assert calls[-1]["body"]["operator"]
        assert calls[-1]["body"]["reason"] == "approved extension"


def test_egress_override_requires_writable_workbench_and_handles_unreachable(store):
    store.plan([])
    egress, _ = _fake_egress_client()
    app_ro = create_app(make_config(store.root, sync_enabled=False), sortie=FakeSortie().client(), egress=egress)
    with TestClient(app_ro) as client:
        sign_in(client)
        r = client.post(f"{P}/egress/budget-override", json={"job": "T-1", "add_usd": 5.0, "reason": "try"})
        assert r.status_code == 409

    def fail_transport(_request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("connection refused")

    broken = EgressClient("http://cp-egress.test", SORTIE_TOKEN, transport=httpx.MockTransport(fail_transport))
    app_down = create_app(make_config(store.root), sortie=FakeSortie().client(), egress=broken)
    with TestClient(app_down) as client:
        sign_in(client)
        assert client.get(f"{P}/egress/usage").status_code == 502


def test_planner_can_read_usage_but_cannot_grant_budget_override(store):
    store.plan([])
    provider = FakeProvider()
    provider.claims["groups"] = ["eng"]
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
    egress, _ = _fake_egress_client()
    app = create_app(
        cfg,
        sortie=FakeSortie().client(),
        egress=egress,
        oidc=OIDCClient(ISSUER, CLIENT_ID, CLIENT_SECRET, REDIRECT, transport=provider.transport()),
    )
    with TestClient(app) as client:
        sign_in_oidc(client, provider)
        assert client.get(f"{P}/egress/usage").status_code == 200
        r = client.post(
            f"{P}/egress/budget-override",
            json={"job": "T-1", "add_usd": 5.0, "reason": "extend"},
        )
        assert r.status_code == 403 and r.json()["error"]["code"] == "role_required"
