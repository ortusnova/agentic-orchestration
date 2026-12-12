"""Backend tests for billing-mode display (api USD, subscription %/calibrating, local tokens)
across egress_routes, fleet, metrics, and ao_cli without fake $0.0000 costs."""

from __future__ import annotations

import io
import json
from datetime import UTC, datetime
from typing import Any

import httpx
import pytest
from fastapi.testclient import TestClient

from tests.workbench.conftest import P, SORTIE_TOKEN, make_config, sign_in
from tests.workbench.fake_sortie import FakeSortie
from workbench.ao_cli import EXIT_OK, format_usage_report, main as ao_main
from workbench.app import create_app
from workbench.egress import (
    ACPGatewayClient,
    EgressClient,
    format_billing_usage,
    format_quota_status,
    format_tokens,
    format_usd,
    normalize_subscription_quota,
    subject_usage_sort_key,
)
from workbench.fleet import build_fleet, lanes_summary, story_states
from workbench.metrics import (
    ACPGatewaySnapshot,
    EgressSnapshot,
    SortieSnapshot,
    SourceStatus,
    compute_scorecard,
    parse_since,
)

NOW = 1_793_700_000.0


def _iso(t: float) -> str:
    return datetime.fromtimestamp(t, UTC).isoformat().replace("+00:00", "Z")


def _mixed_egress_payload() -> dict[str, Any]:
    return {
        "pricing_version": "builtin-2026-01",
        "jobs": {
            "J-LOCAL-SMALL": {
                "id": "J-LOCAL-SMALL",
                "scope": "job",
                "workstream_id": "ws-local",
                "billing_mode": "local",
                "input_tokens": 14100,
                "output_tokens": 4000,
                "cache_read_tokens": 0,
                "cache_write_tokens": 0,
                "total_tokens": 18100,
                "cost_usd": 0.0,  # must be normalized to null, never $0.0000
                "requests": 2,
                "limit_usd": 0.0,
                "limit_tokens": 0,
                "override_usd": 0.0,
                "override_tokens": 0,
                "soft_warned": False,
                "runaway_locked": False,
                "blocked": False,
                "breaches": 0,
            },
            "J-SUB-CAL": {
                "id": "J-SUB-CAL",
                "scope": "job",
                "workstream_id": "ws-sub",
                "billing_mode": "subscription",
                "provider": "agy",
                "account": "work-pro",
                "model": "claude-sonnet-4",
                "input_tokens": 35000,
                "output_tokens": 7300,
                "cache_read_tokens": 0,
                "cache_write_tokens": 0,
                "total_tokens": 42300,
                "requests": 5,
                "limit_usd": 0.0,
                "limit_tokens": 0,
                "override_usd": 0.0,
                "override_tokens": 0,
                "soft_warned": False,
                "runaway_locked": False,
                "blocked": False,
                "breaches": 0,
            },
            "J-API": {
                "id": "J-API",
                "scope": "job",
                "workstream_id": "ws-api",
                "billing_mode": "metered",  # legacy alias -> normalized to "api"
                "input_tokens": 10000,
                "output_tokens": 2000,
                "cache_read_tokens": 0,
                "cache_write_tokens": 0,
                "total_tokens": 12000,
                "cost_usd": 0.42,
                "requests": 3,
                "limit_usd": 5.0,
                "limit_tokens": 0,
                "override_usd": 0.0,
                "override_tokens": 0,
                "soft_warned": False,
                "runaway_locked": False,
                "blocked": False,
                "breaches": 0,
            },
            "J-SUB-UNCAL": {
                "id": "J-SUB-UNCAL",
                "scope": "job",
                "workstream_id": "ws-sub-uncal",
                "billing_mode": "subscription",
                "provider": "agy",
                "account": "fresh-acct",
                "model": "gemini-2.5-pro",
                "input_tokens": 36000,
                "output_tokens": 6300,
                "cache_read_tokens": 0,
                "cache_write_tokens": 0,
                "total_tokens": 42300,
                "cost_usd": None,
                "requests": 4,
                "limit_usd": 0.0,
                "limit_tokens": 0,
                "override_usd": 0.0,
                "override_tokens": 0,
                "soft_warned": False,
                "runaway_locked": False,
                "blocked": False,
                "breaches": 0,
            },
        },
        "workstreams": {
            "ws-api": {
                "id": "ws-api",
                "scope": "workstream",
                "billing_mode": "api",
                "total_tokens": 12000,
                "cost_usd": 0.42,
                "requests": 3,
                "limit_usd": 10.0,
                "limit_tokens": 0,
                "override_usd": 0.0,
                "override_tokens": 0,
                "soft_warned": False,
                "runaway_locked": False,
                "blocked": False,
                "breaches": 0,
            },
            "ws-sub": {
                "id": "ws-sub",
                "scope": "workstream",
                "billing_mode": "subscription",
                "provider": "agy",
                "account": "work-pro",
                "model": "claude-sonnet-4",
                "total_tokens": 42300,
                "cost_usd": 0.0,
                "requests": 5,
                "limit_usd": 0.0,
                "limit_tokens": 0,
                "override_usd": 0.0,
                "override_tokens": 0,
                "soft_warned": False,
                "runaway_locked": False,
                "blocked": False,
                "breaches": 0,
            },
            "ws-local": {
                "id": "ws-local",
                "scope": "workstream",
                "billing_mode": "local",
                "total_tokens": 18100,
                "requests": 2,
                "limit_usd": 0.0,
                "limit_tokens": 0,
                "override_usd": 0.0,
                "override_tokens": 0,
                "soft_warned": False,
                "runaway_locked": False,
                "blocked": False,
                "breaches": 0,
            },
        },
        "billing_modes": {
            "api": {
                "billing_mode": "api",
                "total_tokens": 12000,
                "requests": 3,
                "job_count": 1,
                "cost_usd": 0.42,
            },
            "subscription": {
                "billing_mode": "subscription",
                "total_tokens": 42300,
                "requests": 5,
                "job_count": 1,
                "cost_usd": 0.0,
            },
            "local": {
                "billing_mode": "local",
                "total_tokens": 18100,
                "requests": 2,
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
                "tokens_consumed_in_window": 42300,
                "total_tokens": 42300,
                "requests": 5,
                "estimated_window_capacity_tokens": 235000,
                "estimated_quota_used_pct": 18.0,
                "calibration_samples": 4,
                "confidence": "medium",
            },
            {
                "provider": "agy",
                "account": "fresh-acct",
                "model": "gemini-2.5-pro",
                "billing_mode": "subscription",
                "window": "5h0m0s",
                "window_seconds": 18000,
                "active": True,
                "tokens_consumed_in_window": 42300,
                "total_tokens": 42300,
                "requests": 4,
                "estimated_window_capacity_tokens": None,
                "estimated_quota_used_pct": None,
                "calibration_samples": 0,
                "confidence": "uncalibrated",
            },
        ],
        "overrides": [],
    }


def test_shared_billing_formatters_and_null_cost_sorting():
    assert format_tokens(0) == "0 tok"
    assert format_tokens(850) == "850 tok"
    assert format_tokens(18100) == "18.1k tok"
    assert format_tokens(42300) == "42.3k tok"
    assert format_tokens(999950) == "1.0M tok"
    assert format_tokens(1_250_000) == "1.2M tok"

    assert format_usd(0.42) == "$0.42"
    assert format_usd(0.0042) == "$0.0042"
    assert format_usd(0.00001) == "<$0.0001"
    assert format_usd(0.0) == "$0.00"
    assert format_usd(None) is None

    assert format_quota_status(18.2, 4) == "~18% est. quota"
    assert format_quota_status(None, 0) == "calibrating"

    assert format_billing_usage("api", cost_usd=0.42, total_tokens=12000) == "$0.42"
    assert format_billing_usage("api", cost_usd=0.42, total_tokens=12000, limit_usd=5.0) == "$0.42 / $5.00"
    assert format_billing_usage("api", cost_usd=None, total_tokens=12000) == "12.0k tok"
    assert (
        format_billing_usage(
            "subscription",
            cost_usd=None,
            total_tokens=42300,
            estimated_quota_used_pct=18.0,
            calibration_samples=4,
        )
        == "42.3k tok · ~18% est. quota"
    )
    assert (
        format_billing_usage(
            "subscription",
            cost_usd=None,
            total_tokens=42300,
            estimated_quota_used_pct=None,
            calibration_samples=0,
        )
        == "42.3k tok · calibrating"
    )
    assert format_billing_usage("local", cost_usd=None, total_tokens=18100) == "local · 18.1k tok"

    # Null-safe deterministic sorting: finite API costs desc, then null-cost by total_tokens desc, then id asc.
    # Stray cost_usd=0.0 on subscription/local entries is ignored so non-API rows never sort as API spend.
    rows = [
        {"id": "loc-small", "billing_mode": "local", "cost_usd": 0.0, "total_tokens": 18100},
        {"id": "api-low", "billing_mode": "api", "cost_usd": 0.42, "total_tokens": 12000},
        {"id": "sub-big", "billing_mode": "subscription", "cost_usd": None, "total_tokens": 90000},
        {"id": "api-high", "billing_mode": "api", "cost_usd": 2.50, "total_tokens": 60000},
        {"id": "sub-tie-b", "billing_mode": "subscription", "cost_usd": 0.0, "total_tokens": 42300},
        {"id": "sub-tie-a", "billing_mode": "subscription", "cost_usd": None, "total_tokens": 42300},
    ]
    ordered = [r["id"] for r in sorted(rows, key=subject_usage_sort_key)]
    assert ordered == ["api-high", "api-low", "sub-big", "sub-tie-a", "sub-tie-b", "loc-small"]


def test_subscription_quota_normalization_exposes_window_tokens_used():
    q = normalize_subscription_quota(
        {
            "provider": "agy",
            "account": "work-pro",
            "model": "claude-sonnet-4",
            "window_tokens_used": 42300,
            "estimated_window_capacity_tokens": 235000,
            "calibration_samples": 4,
        },
        source="acp-gateway",
    )
    assert q["window_tokens_used"] == 42300
    assert q["tokens_consumed_in_window"] == 42300
    assert q["estimated_quota_used_pct"] == 18.0
    assert q["calibration_samples"] == 4
    assert q["confidence"] == "medium"


def test_egress_routes_normalize_billing_modes_null_cost_usd_and_subscription_quotas(store):
    store.plan([])
    payload = _mixed_egress_payload()

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/v1/usage":
            return httpx.Response(200, json=payload)
        return httpx.Response(404)

    egress = EgressClient("http://cp-egress.test", SORTIE_TOKEN, transport=httpx.MockTransport(handler))
    app = create_app(make_config(store.root), sortie=FakeSortie().client(), egress=egress)

    with TestClient(app) as client:
        sign_in(client)
        r = client.get(f"{P}/egress/usage")
        assert r.status_code == 200
        data = r.json()

    assert data["jobs"]["J-API"]["billing_mode"] == "api"
    assert data["jobs"]["J-API"]["cost_usd"] == pytest.approx(0.42)
    assert data["jobs"]["J-SUB-CAL"]["billing_mode"] == "subscription"
    assert data["jobs"]["J-SUB-CAL"]["cost_usd"] is None
    assert data["jobs"]["J-LOCAL-SMALL"]["billing_mode"] == "local"
    assert data["jobs"]["J-LOCAL-SMALL"]["cost_usd"] is None

    assert data["workstreams"]["ws-sub"]["cost_usd"] is None
    assert data["workstreams"]["ws-local"]["cost_usd"] is None
    assert data["billing_modes"]["api"]["cost_usd"] == pytest.approx(0.42)
    assert data["billing_modes"]["subscription"]["cost_usd"] is None
    assert data["billing_modes"]["local"]["cost_usd"] is None

    by_acct = {q["account"]: q for q in data["subscription_quotas"]}
    assert by_acct["work-pro"]["window_tokens_used"] == 42300
    assert by_acct["work-pro"]["estimated_quota_used_pct"] == 18.0
    assert by_acct["work-pro"]["calibration_samples"] == 4
    assert by_acct["work-pro"]["confidence"] == "medium"
    assert by_acct["fresh-acct"]["window_tokens_used"] == 42300
    assert by_acct["fresh-acct"]["estimated_quota_used_pct"] is None
    assert by_acct["fresh-acct"]["calibration_samples"] == 0
    assert by_acct["fresh-acct"]["confidence"] == "uncalibrated"


def test_fleet_and_story_states_report_all_billing_modes_without_fake_zero_cost():
    nodes = [
        {"kind": "story", "plan_key": "core/api-job", "title": "API job", "tracker": {"identifier": "ONS-1"}},
        {"kind": "story", "plan_key": "core/sub-cal", "title": "Sub cal", "tracker": {"identifier": "ONS-2"}},
        {"kind": "story", "plan_key": "core/sub-uncal", "title": "Sub uncal", "tracker": {"identifier": "ONS-3"}},
        {"kind": "story", "plan_key": "core/local-job", "title": "Local job", "tracker": {"identifier": "ONS-4"}},
    ]
    state = {
        "generated_at": _iso(NOW),
        "config": {"agent": {"max_concurrent_agents": 4}},
        "host": {"name": "p1", "capacity": {"cpu": 16, "mem_gib": 64, "disk_gib": 500}, "used": {"cpu": 4, "mem_gib": 16, "disk_gib": 50}, "unmanaged": []},
        "running": [
            {
                "issue_identifier": "ONS-1",
                "started_at": _iso(NOW - 120),
                "billing_mode": "api",
                "cost_usd": 0.42,
                "total_tokens": 12000,
            },
            {
                "issue_identifier": "ONS-2",
                "started_at": _iso(NOW - 90),
                "billing_mode": "subscription",
                "provider": "agy",
                "account": "work-pro",
                "model": "claude-sonnet-4",
                "cost_usd": 0.0,  # must not survive as 0.0
                "total_tokens": 42300,
            },
            {
                "issue_identifier": "ONS-3",
                "started_at": _iso(NOW - 60),
                "billing_mode": "subscription",
                "provider": "agy",
                "account": "fresh-acct",
                "model": "gemini-2.5-pro",
                "total_tokens": 42300,
            },
            {
                "issue_identifier": "ONS-4",
                "started_at": _iso(NOW - 30),
                "billing_mode": "local",
                "total_tokens": 18100,
            },
        ],
        "retrying": [],
        "budget_exhausted": [],
        "parked": [],
        "held": [],
        "pulls": [],
        "waits": [],
    }
    egress = _mixed_egress_payload()
    fleet = build_fleet([("p1", state, None)], nodes, now=NOW, egress=egress)
    runs = story_states(fleet)
    summary = lanes_summary(fleet, None)

    assert runs["ONS-1"]["billing_mode"] == "api"
    assert runs["ONS-1"]["cost_usd"] == pytest.approx(0.42)
    assert runs["ONS-1"]["total_tokens"] == 12000

    assert runs["ONS-2"]["billing_mode"] == "subscription"
    assert runs["ONS-2"]["cost_usd"] is None
    assert runs["ONS-2"]["estimated_quota_used_pct"] == 18.0
    assert runs["ONS-2"]["calibration_samples"] == 4
    assert runs["ONS-2"]["confidence"] == "medium"
    assert runs["ONS-2"]["window_tokens_used"] == 42300

    assert runs["ONS-3"]["billing_mode"] == "subscription"
    assert runs["ONS-3"]["cost_usd"] is None
    assert runs["ONS-3"]["estimated_quota_used_pct"] is None
    assert runs["ONS-3"]["calibration_samples"] == 0
    assert runs["ONS-3"]["confidence"] == "uncalibrated"
    assert runs["ONS-3"]["window_tokens_used"] == 42300

    assert runs["ONS-4"]["billing_mode"] == "local"
    assert runs["ONS-4"]["cost_usd"] is None
    assert runs["ONS-4"]["total_tokens"] == 18100

    assert fleet["billing_modes"]["api"]["cost_usd"] == pytest.approx(0.42)
    assert fleet["billing_modes"]["subscription"]["cost_usd"] is None
    assert fleet["billing_modes"]["local"]["cost_usd"] is None
    assert len(fleet["subscription_quotas"]) == 2
    assert summary["billing_modes"]["local"]["cost_usd"] is None
    assert len(summary["subscription_quotas"]) == 2


def test_workbench_metrics_renders_api_subscription_calibrated_calibrating_and_local_without_fake_zero():
    window = parse_since("24h", now=datetime(2026, 12, 11, 16, 0, 0, tzinfo=UTC))
    payload = _mixed_egress_payload()
    egress_snap = EgressSnapshot(
        usage=payload,
        subscription_quotas=[normalize_subscription_quota(q, source="cp-egress") for q in payload["subscription_quotas"]],
        billing_modes={
            "api": {"billing_mode": "api", "total_tokens": 12000, "requests": 3, "job_count": 1, "cost_usd": 0.42},
            "subscription": {"billing_mode": "subscription", "total_tokens": 42300, "requests": 5, "job_count": 1, "cost_usd": None},
            "local": {"billing_mode": "local", "total_tokens": 18100, "requests": 2, "job_count": 1, "cost_usd": None},
        },
        status=SourceStatus("egress", "ok", True),
    )
    sc = compute_scorecard(window, egress=egress_snap)
    doc = sc.as_dict()
    assert doc["billing_modes"]["api"]["cost_usd"] == pytest.approx(0.42)
    assert doc["billing_modes"]["subscription"]["cost_usd"] is None
    assert doc["billing_modes"]["local"]["cost_usd"] is None
    by_acct = {q["account"]: q for q in doc["subscription_quotas"]}
    assert by_acct["work-pro"]["window_tokens_used"] == 42300
    assert by_acct["work-pro"]["estimated_quota_used_pct"] == 18.0
    assert by_acct["fresh-acct"]["estimated_quota_used_pct"] is None
    assert by_acct["fresh-acct"]["calibration_samples"] == 0

    rendered = sc.render_terminal()
    assert "$0.42" in rendered
    assert "42.3k tok · ~18% est. quota" in rendered
    assert "calibrating" in rendered
    assert "local · 18.1k tok" in rendered
    assert "$0.0000" not in rendered

    # Uncalibrated-only subscription quota renders "42.3k tok · calibrating" in Billing Modes too.
    uncal_only = EgressSnapshot(
        subscription_quotas=[normalize_subscription_quota(payload["subscription_quotas"][1], source="acp-gateway")],
        billing_modes={
            "subscription": {"billing_mode": "subscription", "total_tokens": 42300, "requests": 4, "job_count": 1, "cost_usd": None},
        },
        status=SourceStatus("egress", "ok", True),
    )
    sc_uncal = compute_scorecard(window, egress=uncal_only)
    rendered_uncal = sc_uncal.render_terminal()
    assert "42.3k tok · calibrating" in rendered_uncal
    assert "$0.0000" not in rendered_uncal


def test_workbench_metrics_aggregates_run_level_billing_modes_when_egress_absent():
    now_dt = datetime(2026, 12, 11, 16, 0, 0, tzinfo=UTC)
    window = parse_since("24h", now=now_dt)
    sortie_snap = SortieSnapshot(
        state={"running": [], "retrying": []},
        runs=[
            {
                "dispatch_id": "d1",
                "issue_identifier": "ONS-1",
                "started_at": "2026-12-11T14:00:00Z",
                "completed_at": "2026-12-11T14:10:00Z",
                "status": "succeeded",
                "billing_mode": "api",
                "cost_usd": 0.42,
                "total_tokens": 12000,
            },
            {
                "dispatch_id": "d2",
                "issue_identifier": "ONS-2",
                "started_at": "2026-12-11T14:20:00Z",
                "completed_at": "2026-12-11T14:30:00Z",
                "status": "succeeded",
                "billing_mode": "subscription",
                "cost_usd": None,
                "total_tokens": 42300,
            },
            {
                "dispatch_id": "d3",
                "issue_identifier": "ONS-3",
                "started_at": "2026-12-11T14:40:00Z",
                "completed_at": "2026-12-11T14:50:00Z",
                "status": "succeeded",
                "billing_mode": "local",
                "cost_usd": None,
                "total_tokens": 18100,
            },
        ],
        status=SourceStatus("sortie", "ok", True),
    )
    sc = compute_scorecard(window, sortie=sortie_snap)
    doc = sc.as_dict()
    assert doc["billing_modes"]["api"]["cost_usd"] == pytest.approx(0.42)
    assert doc["billing_modes"]["subscription"]["cost_usd"] is None
    assert doc["billing_modes"]["local"]["cost_usd"] is None

    rendered = sc.render_terminal()
    assert "$0.42" in rendered
    assert "42.3k tok · calibrating" in rendered
    assert "local · 18.1k tok" in rendered
    assert "$0.0000" not in rendered


def test_ao_cli_usage_and_quotas_table_and_json_output():
    payload = _mixed_egress_payload()
    payload["configured"] = True
    seen_paths: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen_paths.append(str(request.url))
        if request.url.path in ("/api/egress/usage", "/api/projects/core/egress/usage"):
            return httpx.Response(200, json=payload)
        return httpx.Response(404)

    transport = httpx.MockTransport(handler)
    env = {"AO_CONTROL_PLANE_URL": "https://cp.example.test", "AO_API_TOKEN": "tok"}

    # Plain-text table output via `ao usage`
    out, err = io.StringIO(), io.StringIO()
    code = ao_main(["usage"], env=env, transport=transport, stdout=out, stderr=err)
    assert code == EXIT_OK and err.getvalue() == ""
    text = out.getvalue()
    assert "$0.42" in text
    assert "42.3k tok · ~18% est. quota" in text
    assert "42.3k tok · calibrating" in text
    assert "local · 18.1k tok" in text
    assert "$0.0000" not in text
    # Verify null-safe job ordering: API job before subscription jobs before smaller local job.
    assert text.index("J-API") < text.index("J-SUB-CAL") < text.index("J-LOCAL-SMALL")

    # JSON output via alias `ao quotas --project core --json`
    out_j, err_j = io.StringIO(), io.StringIO()
    code_j = ao_main(["quotas", "--project", "core", "--json"], env=env, transport=transport, stdout=out_j, stderr=err_j)
    assert code_j == EXIT_OK and err_j.getvalue() == ""
    parsed = json.loads(out_j.getvalue())
    assert parsed["jobs"]["J-API"]["billing_mode"] == "api"
    assert parsed["jobs"]["J-API"]["cost_usd"] == pytest.approx(0.42)
    assert parsed["jobs"]["J-SUB-CAL"]["cost_usd"] is None
    assert parsed["jobs"]["J-LOCAL-SMALL"]["cost_usd"] is None
    by_acct = {q["account"]: q for q in parsed["subscription_quotas"]}
    assert by_acct["work-pro"]["window_tokens_used"] == 42300
    assert by_acct["work-pro"]["estimated_quota_used_pct"] == 18.0
    assert by_acct["fresh-acct"]["estimated_quota_used_pct"] is None
    assert by_acct["fresh-acct"]["calibration_samples"] == 0
    assert any("/api/projects/core/egress/usage" in p for p in seen_paths)

    # Unconfigured response renders a clean message
    assert "not configured" in format_usage_report({"configured": False, "jobs": {}, "workstreams": {}, "overrides": []})


def test_workbench_metrics_surfaces_sortie_state_subscription_quotas_without_completed_runs():
    now_dt = datetime(2026, 12, 11, 16, 0, 0, tzinfo=UTC)
    window = parse_since("24h", now=now_dt)
    sortie_snap = SortieSnapshot(
        state={
            "running": [],
            "retrying": [],
            "subscription_quotas": [
                {
                    "provider": "agy",
                    "account": "seeded-zero",
                    "model": "claude-sonnet-4",
                    "window_tokens_used": 42300,
                    "estimated_window_tokens": 235000,
                    "calibration_samples": 0,
                },
            ],
        },
        runs=[],
        status=SourceStatus("sortie", "ok", True),
    )
    sc = compute_scorecard(window, sortie=sortie_snap)
    doc = sc.as_dict()
    assert len(doc["subscription_quotas"]) == 1
    assert doc["subscription_quotas"][0]["calibration_samples"] == 0
    assert doc["subscription_quotas"][0]["estimated_quota_used_pct"] == 18.0
    rendered = sc.render_terminal()
    assert "~18% est. quota" in rendered
    assert "$0.0000" not in rendered


def test_fleet_omits_placeholder_api_zero_tok_when_billing_mode_and_usage_absent():
    """A running job with zero tokens and no billing_mode must not fabricate an `api 0 tok` badge."""
    from workbench.fleet import _billing_of

    assert _billing_of({"tokens": {"input_tokens": 0, "output_tokens": 0, "total_tokens": 0}}) is None
    assert _billing_of({"total_tokens": 0}) is None
    # Explicit billing_mode (e.g. subscription calibrating) or non-zero tokens still surfaces telemetry.
    sub = _billing_of({"billing_mode": "subscription", "total_tokens": 0})
    assert sub is not None and sub["billing_mode"] == "subscription"
    api_nonzero = _billing_of({"total_tokens": 1200})
    assert api_nonzero is not None and api_nonzero["billing_mode"] == "api" and api_nonzero["total_tokens"] == 1200
