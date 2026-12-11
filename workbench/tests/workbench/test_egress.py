"""Workbench proxy routes for cp-egress LLM spend inspection and budget overrides."""

from __future__ import annotations

import asyncio
import json
from datetime import UTC, datetime

import httpx
import pytest
from fastapi.testclient import TestClient

from tests.workbench.conftest import P, SORTIE_TOKEN, make_config, sign_in
from tests.workbench.fake_oidc import CLIENT_ID, CLIENT_SECRET, ISSUER, REDIRECT, FakeProvider
from tests.workbench.fake_sortie import FakeSortie
from tests.workbench.test_identity import sign_in_oidc
from workbench.app import create_app
from workbench.config import Config
from workbench.egress import (
    ACPGatewayClient,
    EgressClient,
    extract_billing_modes,
    extract_subscription_quotas,
    normalize_subscription_quota,
)
from workbench.metrics import MetricsConfig, collect_metrics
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


def _fake_acp_gateway_client(payload: dict | None = None, *, fail: bool = False) -> ACPGatewayClient:
    body = payload or {
        "breaker": {"state": "closed", "trip_count": 3, "blocked_count": 1},
        "billing_modes": {
            "subscription": {
                "billing_mode": "subscription",
                "input_tokens": 240000,
                "output_tokens": 60000,
                "cache_read_tokens": 0,
                "cache_write_tokens": 0,
                "total_tokens": 300000,
                "requests": 6,
                "job_count": 2,
            },
            "local": {
                "billing_mode": "local",
                "input_tokens": 10000,
                "output_tokens": 2000,
                "cache_read_tokens": 0,
                "cache_write_tokens": 0,
                "total_tokens": 12000,
                "requests": 1,
                "job_count": 1,
            },
        },
        "subscription_quotas": [
            {
                "provider": "agy",
                "account": "work-pro",
                "model": "claude-sonnet-4",
                "billing_mode": "subscription",
                "window": "5h0m0s",
                "window_seconds": 18000,
                "active": True,
                "tokens_consumed_in_window": 212500,
                "total_tokens": 212500,
                "requests": 4,
                "estimated_window_tokens": 1000000,
                "estimated_window_capacity_tokens": 425000,
                "estimated_quota_used_pct": 50.0,
                "calibration_samples": 6,
                "confidence": "high",
                "trip_count": 6,
                "last_observed_cooldown": "15m0s",
                "last_observed_cooldown_seconds": 900,
            },
            {
                "provider": "agy",
                "account": "personal-unseeded",
                "model": "gemini-2.5-pro",
                "billing_mode": "subscription",
                "window": "5h0m0s",
                "window_seconds": 18000,
                "active": True,
                "tokens_consumed_in_window": 45000,
                "total_tokens": 45000,
                "requests": 2,
                "estimated_window_capacity_tokens": None,
                "estimated_quota_used_pct": None,
                "calibration_samples": 0,
                "confidence": "uncalibrated",
                "trip_count": 0,
            },
        ],
    }

    def handler(_request: httpx.Request) -> httpx.Response:
        if fail:
            raise httpx.ConnectError("acp-gateway unreachable")
        return httpx.Response(200, json=body)

    return ACPGatewayClient("http://acp-gateway.test", transport=httpx.MockTransport(handler))


def test_config_reads_acp_gateway_url_and_token_fallbacks(tmp_path):
    cfg = Config.from_env({
        "WORKBENCH_HOME": str(tmp_path),
        "WORKBENCH_SORTIE_URL": "http://sortie:7680",
        "WORKBENCH_SORTIE_TOKEN": "sortie-tok",
        "WORKBENCH_SECRET_KEY": "secret",
        "WORKBENCH_PASSWORD_HASH": "hash",
        "WORKBENCH_EGRESS_URL": "http://cp-egress:7691/",
        "WORKBENCH_EGRESS_TOKEN": "egress-tok",
        "WORKBENCH_ACP_GATEWAY_URL": "http://acp-gateway:7692/",
    })
    assert cfg.acp_gateway_url == "http://acp-gateway:7692"
    assert cfg.acp_gateway_token == "egress-tok"

    cfg_explicit = Config.from_env({
        "WORKBENCH_HOME": str(tmp_path),
        "WORKBENCH_SORTIE_URL": "http://sortie:7680",
        "WORKBENCH_SORTIE_TOKEN": "sortie-tok",
        "WORKBENCH_SECRET_KEY": "secret",
        "WORKBENCH_PASSWORD_HASH": "hash",
        "WORKBENCH_ACP_GATEWAY_URL": "http://acp-gateway:7692",
        "WORKBENCH_ACP_GATEWAY_TOKEN": "acp-tok",
    })
    assert cfg_explicit.acp_gateway_token == "acp-tok"


def test_subscription_quota_normalization_seed_null_and_legacy_windows():
    # Uncalibrated + unseeded -> null capacity and null percentage.
    unseeded = normalize_subscription_quota(
        {
            "provider": "agy",
            "account": "acct-a",
            "model": "claude-sonnet-4",
            "total_tokens": 50000,
            "calibration_samples": 0,
            "confidence": "uncalibrated",
            "estimated_window_capacity_tokens": None,
            "estimated_quota_used_pct": None,
        },
        source="acp-gateway",
    )
    assert unseeded["confidence"] == "uncalibrated"
    assert unseeded["estimated_window_capacity_tokens"] is None
    assert unseeded["estimated_quota_used_pct"] is None
    assert unseeded["source"] == "acp-gateway"

    # Legacy subscription_windows payload (no subscription_quotas key) falls back to seed hint cleanly.
    legacy = extract_subscription_quotas(
        {
            "subscription_windows": [
                {
                    "provider": "cloud-sub",
                    "account": "team",
                    "model": "claude-sonnet-4",
                    "total_tokens": 250000,
                    "estimated_window_tokens": 1000000,
                    "window_seconds": 18000,
                    "active": True,
                }
            ]
        },
        source="cp-egress",
    )
    assert len(legacy) == 1
    assert legacy[0]["confidence"] == "uncalibrated"
    assert legacy[0]["calibration_samples"] == 0
    assert legacy[0]["estimated_window_capacity_tokens"] == 1000000
    assert legacy[0]["estimated_quota_used_pct"] == 25.0

    # Billing mode extraction normalizes legacy "metered" -> "api" and never invents cost_usd for subscription/local.
    bm = extract_billing_modes({
        "jobs": {
            "J-API": {"billing_mode": "metered", "total_tokens": 1000, "cost_usd": 0.05, "requests": 1},
            "J-SUB": {"billing_mode": "subscription", "total_tokens": 2000, "requests": 2},
            "J-LOC": {"billing_mode": "local", "total_tokens": 3000, "requests": 3},
        }
    })
    assert bm["api"]["cost_usd"] == pytest.approx(0.05)
    assert bm["subscription"]["cost_usd"] is None
    assert bm["local"]["cost_usd"] is None


def test_egress_client_subscription_telemetry_ingests_both_and_degrades_gracefully():
    def egress_handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/v1/usage":
            return httpx.Response(
                200,
                json={
                    "billing_modes": {
                        "api": {"billing_mode": "api", "total_tokens": 12000, "requests": 1, "job_count": 1, "cost_usd": 0.06},
                        "subscription": {"billing_mode": "subscription", "total_tokens": 100000, "requests": 2, "job_count": 1},
                    },
                    "subscription_quotas": [
                        {
                            "provider": "cloud-sub",
                            "account": "team-pro",
                            "model": "claude-sonnet-4",
                            "tokens_consumed_in_window": 100000,
                            "total_tokens": 100000,
                            "estimated_window_capacity_tokens": 100000,
                            "estimated_quota_used_pct": 100.0,
                            "calibration_samples": 1,
                            "confidence": "low",
                        }
                    ],
                },
            )
        return httpx.Response(404)

    def acp_handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/v1/acp/status":
            return httpx.Response(
                200,
                json={
                    "breaker": {"state": "closed"},
                    "billing_modes": {
                        "subscription": {"billing_mode": "subscription", "total_tokens": 212500, "requests": 4, "job_count": 2},
                    },
                    "subscription_quotas": [
                        {
                            "provider": "agy",
                            "account": "work-pro",
                            "model": "claude-sonnet-4",
                            "tokens_consumed_in_window": 212500,
                            "total_tokens": 212500,
                            "estimated_window_capacity_tokens": 425000,
                            "estimated_quota_used_pct": 50.0,
                            "calibration_samples": 6,
                            "confidence": "high",
                        }
                    ],
                },
            )
        return httpx.Response(404)

    async def run_both():
        client = EgressClient(
            "http://cp-egress.test",
            SORTIE_TOKEN,
            transport=httpx.MockTransport(egress_handler),
            acp_gateway_url="http://acp-gateway.test",
            acp_gateway_transport=httpx.MockTransport(acp_handler),
        )
        try:
            return await client.subscription_telemetry()
        finally:
            await client.aclose()

    res = asyncio.run(run_both())
    assert res["warnings"] == []
    assert res["sources"]["cp_egress"]["available"] is True
    assert res["sources"]["acp_gateway"] == {"configured": True, "available": True}
    assert len(res["subscription_quotas"]) == 2
    by_src = {q["source"]: q for q in res["subscription_quotas"]}
    assert by_src["acp-gateway"]["confidence"] == "high"
    assert by_src["acp-gateway"]["estimated_quota_used_pct"] == 50.0
    assert by_src["cp-egress"]["confidence"] == "low"
    assert by_src["cp-egress"]["estimated_quota_used_pct"] == 100.0
    assert res["billing_modes"]["api"]["cost_usd"] == pytest.approx(0.06)
    assert res["billing_modes"]["subscription"]["total_tokens"] == 312500
    assert res["billing_modes"]["subscription"]["cost_usd"] is None

    # Graceful degradation when acp-gateway is unreachable.
    def acp_down(_request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("refused")

    async def run_degraded():
        client = EgressClient(
            "http://cp-egress.test",
            SORTIE_TOKEN,
            transport=httpx.MockTransport(egress_handler),
            acp_gateway_url="http://acp-gateway.test",
            acp_gateway_transport=httpx.MockTransport(acp_down),
        )
        try:
            return await client.subscription_telemetry()
        finally:
            await client.aclose()

    degraded = asyncio.run(run_degraded())
    assert degraded["sources"]["cp_egress"]["available"] is True
    assert degraded["sources"]["acp_gateway"]["available"] is False
    assert len(degraded["subscription_quotas"]) == 1
    assert any("acp-gateway" in w for w in degraded["warnings"])


def test_egress_routes_merge_acp_gateway_subscription_quotas_and_degrade_gracefully(store):
    store.plan([])
    egress, _ = _fake_egress_client()
    acp = _fake_acp_gateway_client()
    app = create_app(make_config(store.root), sortie=FakeSortie().client(), egress=egress, acp_gateway=acp)
    with TestClient(app) as client:
        sign_in(client)
        r = client.get(f"{P}/egress/usage")
        assert r.status_code == 200
        data = r.json()
        assert data["configured"] is True
        assert data["acp_gateway_configured"] is True
        assert data["acp_breaker"]["state"] == "closed"
        assert len(data["subscription_quotas"]) == 2
        by_acct = {q["account"]: q for q in data["subscription_quotas"]}
        assert by_acct["work-pro"]["confidence"] == "high"
        assert by_acct["work-pro"]["estimated_quota_used_pct"] == 50.0
        assert by_acct["personal-unseeded"]["confidence"] == "uncalibrated"
        assert by_acct["personal-unseeded"]["estimated_quota_used_pct"] is None
        assert data["billing_modes"]["api"]["cost_usd"] == pytest.approx(2.50)
        assert data["billing_modes"]["subscription"]["cost_usd"] is None
        assert data["billing_modes"]["local"]["cost_usd"] is None

    # When acp-gateway is unreachable, /egress/usage still serves cp-egress data with a warning.
    egress2, _ = _fake_egress_client()
    acp_down = _fake_acp_gateway_client(fail=True)
    app_degraded = create_app(make_config(store.root), sortie=FakeSortie().client(), egress=egress2, acp_gateway=acp_down)
    with TestClient(app_degraded) as client:
        sign_in(client)
        r2 = client.get(f"{P}/egress/usage")
        assert r2.status_code == 200
        d2 = r2.json()
        assert d2["jobs"]["T-1"]["cost_usd"] == pytest.approx(2.50)
        assert any("acp-gateway" in w for w in d2["warnings"])


def test_metrics_collects_egress_and_acp_gateway_subscription_quotas_gracefully():
    now = datetime(2026, 12, 11, 16, 0, 0, tzinfo=UTC)
    egress, _ = _fake_egress_client()
    acp = _fake_acp_gateway_client()
    sortie = FakeSortie()

    async def run_ok():
        s_client = sortie.client()
        try:
            cfg = MetricsConfig(
                since="24h",
                sortie_url="http://sortie.test",
                sortie_token=sortie.token,
                egress_url="http://user:secret@cp-egress.test:7691",
                acp_gateway_url="http://user:secret@acp-gateway.test:7692",
            )
            return await collect_metrics(
                cfg,
                now=now,
                sortie_client=s_client,
                egress_client=egress,
                acp_gateway_client=acp,
            )
        finally:
            await s_client.aclose()
            await egress.aclose()
            await acp.aclose()

    sc = asyncio.run(run_ok())
    doc = sc.as_dict()
    assert doc["sources"]["egress"]["status"] == "ok"
    assert doc["sources"]["acp_gateway"]["status"] == "ok"
    # Credentials must be stripped from reported source URLs.
    assert "secret" not in json.dumps(doc)
    assert doc["sources"]["acp_gateway"]["details"]["url"] == "http://acp-gateway.test:7692"
    assert doc["sources"]["egress"]["details"]["url"] == "http://cp-egress.test:7691"

    assert len(doc["subscription_quotas"]) == 2
    by_acct = {q["account"]: q for q in doc["subscription_quotas"]}
    assert by_acct["work-pro"]["calibration_samples"] == 6
    assert by_acct["work-pro"]["confidence"] == "high"
    assert by_acct["personal-unseeded"]["estimated_quota_used_pct"] is None
    assert doc["billing_modes"]["api"]["cost_usd"] == pytest.approx(2.50)
    assert doc["billing_modes"]["subscription"]["cost_usd"] is None
    assert doc["acp_breaker"]["state"] == "closed"

    rendered = sc.render_terminal()
    assert "Subscription Quotas" in rendered
    assert "Billing Modes" in rendered
    assert "agy/work-pro/claude-sonnet-4" in rendered

    # Unreachable acp-gateway degrades gracefully without crashing collect_metrics.
    acp_broken = _fake_acp_gateway_client(fail=True)

    async def run_broken():
        try:
            cfg = MetricsConfig(since="24h", acp_gateway_url="http://acp-gateway.test:7692")
            return await collect_metrics(cfg, now=now, acp_gateway_client=acp_broken)
        finally:
            await acp_broken.aclose()

    sc_broken = asyncio.run(run_broken())
    doc_broken = sc_broken.as_dict()
    assert doc_broken["sources"]["acp_gateway"]["status"] == "error"
    assert doc_broken["sources"]["acp_gateway"]["available"] is False
    assert doc_broken["subscription_quotas"] == []
    assert any("acp_gateway:" in w for w in doc_broken["warnings"])
