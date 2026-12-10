"""Offline unit tests for `workbench metrics` (factory throughput scorecard)."""

from __future__ import annotations

import asyncio
import json
import re
import subprocess
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import httpx
import pytest

from tests.conftest import StoreBuilder, breakdown, deliverable
from tests.workbench.fake_sortie import FakeSortie
from workbench import cli
from workbench.delivery import GitHubClient
from workbench.metrics import (
    SCHEMA_VERSION,
    GitHubSnapshot,
    MetricsConfig,
    SortieSnapshot,
    SourceStatus,
    clip_interval,
    collect_metrics,
    compute_scorecard,
    fetch_github,
    fetch_openobserve,
    fetch_sortie,
    format_duration,
    format_iso,
    load_spec_store_snapshot,
    merge_intervals,
    parse_since,
    percentile,
    summarize_openobserve_payload,
)
from workbench.sortie import SortieClient

NOW = datetime(2026, 12, 10, 18, 0, 0, tzinfo=UTC)


def iso_at(delta_seconds: float) -> str:
    """RFC3339 timestamp at ``NOW + delta_seconds``."""
    return format_iso(NOW + timedelta(seconds=delta_seconds))


# ---------------------------------------------------------------------------
# Fake HTTP transports for GitHub and OpenObserve (fully offline)
# ---------------------------------------------------------------------------


class FakeGitHubMetricsAPI:
    """In-memory GitHub REST API covering pulls, commit check-runs, and actions runs."""

    def __init__(self, token: str = "gh-test-token"):
        self.token = token
        self.pulls: list[dict[str, Any]] = []
        self.check_runs: dict[str, list[dict[str, Any]]] = {}
        self.workflow_runs: list[dict[str, Any]] = []
        self.unreachable = False
        self.status_override: int | None = None
        self.actions_status_override: int | None = None
        self.requests: list[tuple[str, str, dict[str, str]]] = []

    def client(self, token: str | None = None) -> GitHubClient:
        return GitHubClient(
            "https://github-metrics.test",
            self.token if token is None else token,
            transport=httpx.MockTransport(self.handle),
        )

    def handle(self, request: httpx.Request) -> httpx.Response:
        if self.unreachable:
            raise httpx.ConnectError("github unreachable", request=request)
        self.requests.append((request.method, request.url.path, dict(request.url.params)))
        if request.headers.get("authorization") != f"Bearer {self.token}":
            return httpx.Response(401, json={"message": "Bad credentials"})
        if self.status_override is not None:
            return httpx.Response(self.status_override, json={"message": "rate limited"})

        path = request.url.path
        if re.fullmatch(r"/repos/[^/]+/[^/]+/pulls", path):
            return httpx.Response(200, json=self.pulls)
        m_chk = re.fullmatch(r"/repos/[^/]+/[^/]+/commits/([^/]+)/check-runs", path)
        if m_chk:
            sha = m_chk.group(1)
            runs = self.check_runs.get(sha, [])
            return httpx.Response(200, json={"total_count": len(runs), "check_runs": runs})
        if re.fullmatch(r"/repos/[^/]+/[^/]+/actions/runs", path):
            if self.actions_status_override is not None:
                return httpx.Response(self.actions_status_override, json={"message": "actions disabled"})
            return httpx.Response(200, json={"total_count": len(self.workflow_runs), "workflow_runs": self.workflow_runs})
        return httpx.Response(404, json={"message": "Not Found"})


class FakeOpenObserveAPI:
    """In-memory OpenObserve `_search` endpoint behind httpx.MockTransport."""

    def __init__(self, hits: list[dict[str, Any]] | None = None, *, total: int | None = None):
        self.hits = list(hits or [])
        self.total = total
        self.unreachable = False
        self.status_code = 200
        self.raw_text: str | None = None
        self.requests: list[dict[str, Any]] = []

    def client(self) -> httpx.AsyncClient:
        return httpx.AsyncClient(transport=httpx.MockTransport(self.handle))

    def handle(self, request: httpx.Request) -> httpx.Response:
        if self.unreachable:
            raise httpx.ConnectError("openobserve unreachable", request=request)
        self.requests.append(
            {
                "method": request.method,
                "url": str(request.url),
                "authorization": request.headers.get("authorization"),
                "body": json.loads(request.content) if request.content else None,
            }
        )
        if self.status_code >= 400:
            return httpx.Response(self.status_code, text="service unavailable")
        if self.raw_text is not None:
            return httpx.Response(200, text=self.raw_text, headers={"content-type": "text/plain"})
        return httpx.Response(
            200,
            json={
                "took": 12,
                "total": self.total if self.total is not None else len(self.hits),
                "hits": self.hits,
            },
        )


def _build_sample_store(tmp_path: Path) -> StoreBuilder:
    """Create a schema-valid spec store with delivered, ready, blocked, and unapproved stories."""
    sb = StoreBuilder(tmp_path / "spec-store", specs_for_covers=True)
    sb.plan([("alpha", []), ("beta", ["alpha"]), ("gamma", [])])
    sb.change(
        "alpha",
        breakdown(
            deliverable("s-done", delivered_by=["org/repo#10"]),
            deliverable("s-ready-1", depends_on=["s-done"]),
            deliverable("s-ready-2"),
            deliverable("s-dep-blocked", depends_on=["s-ready-1"]),
            deliverable("s-fault-held"),
            deliverable("s-budget-held"),
            deliverable("s-running"),
            status="approved",
        ),
    )
    sb.change(
        "beta",
        breakdown(
            deliverable("b-change-blocked"),
            status="approved",
        ),
    )
    sb.change(
        "gamma",
        breakdown(
            deliverable("g-draft-1"),
            deliverable("g-draft-2"),
            status="draft",
        ),
    )
    return sb


# ---------------------------------------------------------------------------
# 1. Window parsing & math primitives
# ---------------------------------------------------------------------------


def test_parse_since_relative_durations():
    w12 = parse_since("12h", now=NOW)
    assert w12.since_spec == "12h"
    assert w12.duration_seconds == 12 * 3600
    assert w12.start == NOW - timedelta(hours=12)
    assert w12.end == NOW

    w24 = parse_since("24h", now=NOW)
    assert w24.duration_seconds == 86400.0

    w7d = parse_since("7d", now=NOW)
    assert w7d.duration_seconds == 7 * 86400.0

    w_compound = parse_since("1d12h30m", now=NOW)
    assert w_compound.duration_seconds == 86400.0 + 12 * 3600.0 + 30 * 60.0


def test_parse_since_rfc3339_timestamps():
    w_utc = parse_since("2026-12-09T18:00:00Z", now=NOW)
    assert w_utc.duration_seconds == 86400.0
    assert w_utc.start_iso == "2026-12-09T18:00:00Z"

    # -07:00 offset: 2026-12-10T05:00:00-07:00 == 2026-12-10T12:00:00Z (6h before NOW)
    w_offset = parse_since("2026-12-10T05:00:00-07:00", now=NOW)
    assert w_offset.duration_seconds == 6 * 3600.0
    assert w_offset.start_iso == "2026-12-10T12:00:00Z"


@pytest.mark.parametrize(
    "bad_spec",
    [
        "",
        "   ",
        "0h",
        "-24h",
        "nonsense",
        "2026-12-09T12:00:00",  # missing timezone
        "2026-12-10T18:00:00Z",  # equal to NOW
        "2026-12-11T00:00:00Z",  # in the future
    ],
)
def test_parse_since_rejects_invalid_values(bad_spec: str):
    with pytest.raises(ValueError):
        parse_since(bad_spec, now=NOW)


def test_percentile_clip_and_merge_intervals():
    assert percentile([], 50) is None
    assert percentile([42.0], 50) == 42.0
    assert percentile([42.0], 90) == 42.0
    assert percentile([10.0, 20.0, 30.0, 40.0, 50.0], 50) == 30.0
    assert percentile([10.0, 20.0, 30.0, 40.0, 50.0], 90) == pytest.approx(46.0)

    assert clip_interval(0, 100, 20, 80) == 60.0
    assert clip_interval(0, 10, 20, 80) == 0.0
    assert clip_interval(90, 120, 20, 80) == 0.0
    assert clip_interval(10, 50, 20, 80) == 30.0
    assert clip_interval(50, 100, 20, 80) == 30.0

    assert merge_intervals([]) == 0.0
    assert merge_intervals([(0, 100), (50, 150), (200, 260)]) == 210.0

    assert format_duration(None) == "n/a"
    assert format_duration(45) == "45s"
    assert format_duration(125) == "2m 05s"
    assert format_duration(3720) == "1h 02m"
    assert format_duration(90000) == "1d 01h"


# ---------------------------------------------------------------------------
# 2. Full scorecard computation across all 4 sources
# ---------------------------------------------------------------------------


def test_full_scorecard_all_sources_and_metrics(tmp_path: Path):
    sortie = FakeSortie()
    sortie.max_agents = 4
    sortie.extra_state["workers"] = {
        "workers": [
            {"id": "p1", "gone": False, "declaration": {"run_slots": 2, "pressure": "low", "pressure_gate_open": True}},
            {"id": "taichi", "gone": False, "declaration": {"run_slots": 2, "pressure": "low", "pressure_gate_open": True}},
        ]
    }
    # 1 currently running story (started 600s ago) and 1 retrying story
    sortie.run("alpha/s-running", "sess-live", stage="implement", worker="p1", started_at=iso_at(-600))
    sortie.retrying["ONS-RETRY"] = {"issue_identifier": "ONS-RETRY", "attempt": 2}

    # Open platform fault holding alpha/s-fault-held, and budget exhaustion holding alpha/s-budget-held
    sortie.platform_fault(
        "fault-gh-scope",
        ["alpha/s-fault-held"],
        "GitHub token missing workflow scope",
        action="Add workflow scope to Sortie token",
        where="GitHub App settings",
        fault_class="token_scope",
        recorded_at=iso_at(-7200),
    )
    sortie.budget_exhausted = [{"issue_identifier": "alpha/s-budget-held", "used_sessions": 6, "budget_sessions": 6}]

    # Finished runs in the 24h window:
    # Story A (ONS-1):
    #   build run 1: -7200 .. -6600 (600s, failed)
    #   ci-fix run 2: -6200 .. -5900 (300s, succeeded, reaction_kind="ci_failed")
    #   PR #101: created -6600, CI check runs -5900..-5300 (600s), merged -5000 (review wait 300s)
    #   Total cycle for ONS-1: -7200 .. -5000 = 2200s; build=900s, ci=600s, review=300s
    # Story B (ONS-2):
    #   build run 1: -4000 .. -3400 (600s, stopped)
    #   build run 2: -3300 .. -2700 (600s, succeeded)
    #   PR #102: created -2700, CI check runs -2700..-2400 (300s), merged -2100 (review wait 300s)
    #   Total cycle for ONS-2: -4000 .. -2100 = 1900s; build=1200s, ci=300s, review=300s
    # Story C (ONS-3):
    #   build run 1: -2000 .. -1700 (300s, succeeded)
    #   PR #103: created -1700, CI check runs -1700..-800 (900s), merged -500 (review wait 300s)
    #   Total cycle for ONS-3: -2000 .. -500 = 1500s; build=300s, ci=900s, review=300s
    sortie.runs = [
        {
            "dispatch_id": "d-1a",
            "issue_identifier": "ONS-1",
            "rule_name": "implement",
            "status": "failed",
            "started_at": iso_at(-7200),
            "completed_at": iso_at(-6600),
        },
        {
            "dispatch_id": "d-1b",
            "issue_identifier": "ONS-1",
            "rule_name": "ci-fix",
            "reaction_kind": "ci_failed",
            "attempt": 2,
            "status": "succeeded",
            "started_at": iso_at(-6200),
            "completed_at": iso_at(-5900),
        },
        {
            "dispatch_id": "d-2a",
            "issue_identifier": "ONS-2",
            "rule_name": "implement",
            "status": "stopped",
            "started_at": iso_at(-4000),
            "completed_at": iso_at(-3400),
        },
        {
            "dispatch_id": "d-2b",
            "issue_identifier": "ONS-2",
            "rule_name": "implement",
            "attempt": 2,
            "status": "succeeded",
            "started_at": iso_at(-3300),
            "completed_at": iso_at(-2700),
        },
        {
            "dispatch_id": "d-3a",
            "issue_identifier": "ONS-3",
            "rule_name": "implement",
            "status": "succeeded",
            "started_at": iso_at(-2000),
            "completed_at": iso_at(-1700),
        },
    ]

    gh = FakeGitHubMetricsAPI()
    gh.pulls = [
        {
            "number": 101,
            "title": "ONS-1: first feature",
            "state": "closed",
            "head": {"ref": "sortie/ons-1", "sha": "sha101"},
            "created_at": iso_at(-6600),
            "updated_at": iso_at(-5000),
            "merged_at": iso_at(-5000),
        },
        {
            "number": 102,
            "title": "ONS-2: second feature",
            "state": "closed",
            "head": {"ref": "sortie/ons-2", "sha": "sha102"},
            "created_at": iso_at(-2700),
            "updated_at": iso_at(-2100),
            "merged_at": iso_at(-2100),
        },
        {
            "number": 103,
            "title": "ONS-3: third feature",
            "state": "closed",
            "head": {"ref": "sortie/ons-3", "sha": "sha103"},
            "created_at": iso_at(-1700),
            "updated_at": iso_at(-500),
            "merged_at": iso_at(-500),
        },
    ]
    gh.check_runs = {
        "sha101": [
            {"name": "unit-tests", "status": "completed", "conclusion": "success", "started_at": iso_at(-5900), "completed_at": iso_at(-5600)},
            {"name": "e2e-suite", "status": "completed", "conclusion": "failure", "started_at": iso_at(-5900), "completed_at": iso_at(-5300)},
        ],
        "sha102": [
            {"name": "unit-tests", "status": "completed", "conclusion": "success", "started_at": iso_at(-2700), "completed_at": iso_at(-2400)},
        ],
        "sha103": [
            {"name": "e2e-suite", "status": "completed", "conclusion": "success", "started_at": iso_at(-1700), "completed_at": iso_at(-800)},
        ],
    }

    oo = FakeOpenObserveAPI(
        hits=[
            {"_source": {"service": "worker-daemon", "level": "error", "error": "vm boot timeout"}},
            {"_source": {"service": "worker-daemon", "level": "error", "error": "vm boot timeout"}},
            {"_source": {"service": "sortie", "level": "warn", "deferral_reason": "psi_mem"}},
            {"_source": {"service": "worker-daemon", "level": "info", "pressure_gate_open": False}},
        ]
    )

    store = _build_sample_store(tmp_path)

    async def run():
        s_client = sortie.client()
        g_client = gh.client()
        o_client = oo.client()
        try:
            cfg = MetricsConfig(
                since="24h",
                sortie_url="http://sortie.test",
                sortie_token=sortie.token,
                repo="org/repo",
                github_token=gh.token,
                store_path=str(store.root),
                openobserve_url="http://oo.test",
                openobserve_org="prod",
                openobserve_stream="factory",
                openobserve_token="oo-secret",
                top=6,
            )
            return await collect_metrics(
                cfg,
                now=NOW,
                sortie_client=s_client,
                github_client=g_client,
                openobserve_client=o_client,
            )
        finally:
            await s_client.aclose()
            await g_client.aclose()
            await o_client.aclose()

    sc = asyncio.run(run())
    doc = sc.as_dict()

    # Sources all ok
    assert doc["schema_version"] == SCHEMA_VERSION
    assert doc["warnings"] == []
    for src_name in ("sortie", "github", "spec_store", "openobserve"):
        assert doc["sources"][src_name]["status"] == "ok"
        assert doc["sources"][src_name]["available"] is True

    # 1. Cycle time: [1500, 1900, 2200] -> median=1900, p90=2140
    assert doc["cycle_time"]["count"] == 3
    assert doc["cycle_time"]["median_seconds"] == 1900.0
    assert doc["cycle_time"]["p90_seconds"] == pytest.approx(2140.0)
    assert doc["cycle_time"]["min_seconds"] == 1500.0
    assert doc["cycle_time"]["max_seconds"] == 2200.0

    # 2. Phase split:
    # build samples = [300, 900, 1200] -> median 900
    # ci samples = [300, 600, 900] -> median 600
    # review samples = [300, 300, 300] -> median 300
    # total median = 1800 -> shares: 50.0%, 33.33%, 16.67%
    ps = doc["phase_split"]
    assert ps["complete"] is True
    assert ps["missing_phases"] == []
    assert ps["build"]["median_seconds"] == 900.0
    assert ps["ci"]["median_seconds"] == 600.0
    assert ps["review"]["median_seconds"] == 300.0
    assert ps["build"]["share_pct"] == 50.0
    assert ps["ci"]["share_pct"] == pytest.approx(33.33, abs=0.01)
    assert ps["review"]["share_pct"] == pytest.approx(16.67, abs=0.01)

    # 3. Retry & rework: 5 finished runs, 3 completed stories -> 1.67 runs/story
    rr = doc["retry_rework"]
    assert rr["total_runs"] == 5
    assert rr["completed_stories"] == 3
    assert rr["runs_per_completed_story"] == pytest.approx(1.67, abs=0.01)
    assert rr["succeeded_runs"] == 3
    assert rr["failed_runs"] == 1
    assert rr["stopped_runs"] == 1
    assert rr["ci_retry_runs"] == 1
    assert rr["failed_ratio"] == pytest.approx(0.2)
    assert rr["stopped_ratio"] == pytest.approx(0.2)
    assert rr["ci_retry_ratio"] == pytest.approx(0.2)
    assert rr["retrying_now"] == 1
    assert [s["story"] for s in rr["most_retried_stories"]] == ["ONS-1", "ONS-2"]

    # 4. Worker slot utilization:
    # Active run-time: 600 + 300 + 600 + 600 + 300 (finished) + 600 (live) = 3000s
    # Available slot-time: 4 slots * 86400s = 345600s
    wu = doc["worker_utilization"]
    assert wu["available"] is True
    assert wu["active_run_seconds"] == 3000.0
    assert wu["available_slot_seconds"] == 345600.0
    assert wu["utilization_pct"] == pytest.approx((3000.0 / 345600.0) * 100.0, abs=0.01)
    assert wu["total_slots"] == 4
    assert wu["current_busy_slots"] == 1
    assert wu["current_free_slots"] == 3

    # 5. Queue depth:
    # approved_ready: alpha/s-ready-1, alpha/s-ready-2 (2)
    # blocked: alpha/s-dep-blocked (dep), alpha/s-fault-held (fault), alpha/s-budget-held (budget), beta/b-change-blocked (change dep) -> 4
    # unapproved: alpha/s-draft, beta/b-draft (2)
    # in_progress: alpha/s-running + ONS-RETRY (2)
    qd = doc["queue_depth"]
    assert qd["available"] is True
    assert qd["approved_ready"] == 2
    assert qd["blocked"] == 4
    assert qd["unapproved"] == 2
    assert qd["in_progress"] == 2
    assert qd["total_backlog"] == 8
    assert qd["blocked_breakdown"] == {
        "dependencies": 2,
        "platform_faults": 1,
        "budget_exhausted": 1,
        "parked": 0,
        "holds": 0,
    }

    # CI jobs ranked slowest first
    assert [j["name"] for j in doc["ci_jobs"]] == ["e2e-suite", "unit-tests"]
    assert doc["ci_jobs"][0]["median_seconds"] == 750.0
    assert doc["ci_jobs"][0]["failure_count"] == 1

    # OpenObserve summary & request payload verification
    assert doc["openobserve"]["total_hits"] == 4
    assert doc["openobserve"]["error_count"] == 2
    assert doc["openobserve"]["warn_count"] == 1
    assert doc["openobserve"]["deferral_count"] == 2
    assert doc["openobserve"]["deferrals_by_reason"] == {"pressure_gate": 1, "psi_mem": 1}
    assert doc["openobserve"]["top_errors"] == [{"message": "vm boot timeout", "count": 2}]
    assert len(oo.requests) == 1
    assert oo.requests[0]["authorization"] == "Bearer oo-secret"
    assert "/api/prod/_search" in oo.requests[0]["url"]

    # 6. Choke points: platform fault ranks #1
    assert len(doc["choke_points"]) >= 4
    assert doc["choke_points"][0]["rank"] == 1
    assert doc["choke_points"][0]["category"] == "platform_fault"
    assert doc["choke_points"][0]["subject"] == "fault-gh-scope"
    categories = {cp["category"] for cp in doc["choke_points"]}
    assert "slow_ci_job" in categories
    assert "phase_sink" in categories

    # Terminal output renders cleanly and deterministically
    rendered_a = sc.render_terminal()
    rendered_b = sc.render_terminal()
    assert rendered_a == rendered_b
    for heading in (
        "Factory Throughput Scorecard",
        "1. Story Cycle Time",
        "2. Phase Duration Split",
        "3. Retry & Rework Rate",
        "4. Worker Slot Utilization",
        "5. Queue Depth",
        "6. Ranked Top Choke Points",
        "Slowest CI Jobs",
        "OpenObserve Summary",
        "fault-gh-scope",
        "e2e-suite",
    ):
        assert heading in rendered_a


# ---------------------------------------------------------------------------
# 3. Window clipping & deduplication
# ---------------------------------------------------------------------------


def test_window_clipping_and_deduplication():
    window = parse_since("2h", now=NOW)  # window: [-7200, 0]
    sortie = FakeSortie()
    sortie.max_agents = 2
    sortie.runs = [
        # Completely before window -> must be excluded (0s active, not counted in total_runs)
        {
            "dispatch_id": "d-old",
            "issue_identifier": "ONS-OLD",
            "status": "succeeded",
            "started_at": iso_at(-12000),
            "completed_at": iso_at(-7200),  # exact boundary -> 0 overlap
        },
        # Straddles window start: started -9000, ended -5400 -> 1800s inside window
        {
            "dispatch_id": "d-straddle",
            "issue_identifier": "ONS-STRADDLE",
            "status": "succeeded",
            "started_at": iso_at(-9000),
            "completed_at": iso_at(-5400),
        },
        # Fully inside window: -3600 .. -1800 -> 1800s inside window
        {
            "dispatch_id": "d-inside",
            "issue_identifier": "ONS-INSIDE",
            "status": "succeeded",
            "started_at": iso_at(-3600),
            "completed_at": iso_at(-1800),
        },
    ]
    # Duplicate dispatch_id still in state["running"] (poll race) -> must NOT double-count!
    sortie.run("ONS-INSIDE", "s-dup", dispatch_id="d-inside", started_at=iso_at(-3600))
    # Live run that started BEFORE window start -> clipped to full 7200s window
    sortie.run("ONS-LONG", "s-long", dispatch_id="d-long", started_at=iso_at(-10000))

    async def run():
        client = sortie.client()
        try:
            snap = await fetch_sortie(client, window, sortie_url="http://sortie.test")
        finally:
            await client.aclose()
        return compute_scorecard(window, sortie=snap)

    sc = asyncio.run(run())
    doc = sc.as_dict()

    # FakeSortie filters `/api/v1/runs?since=...` by `started_at >= since`, so let's also verify
    # direct compute_scorecard with pre-window straddling run preserved!
    from workbench.metrics import SortieSnapshot, SourceStatus

    direct_snap = SortieSnapshot(
        state={
            "running": list(sortie.running.values()),
            "retrying": [],
            "config": {"agent": {"max_concurrent_agents": 2}},
        },
        runs=sortie.runs,
        status=SourceStatus("sortie", "ok", True),
    )
    direct = compute_scorecard(window, sortie=direct_snap).as_dict()

    # Active run-time: d-straddle (1800) + d-inside (1800) + d-long (7200) = 10800s
    # Available slot-time: 2 slots * 7200s = 14400s -> 75.0% utilization
    assert direct["retry_rework"]["total_runs"] == 2  # d-straddle and d-inside (d-old excluded)
    assert direct["worker_utilization"]["active_run_seconds"] == 10800.0
    assert direct["worker_utilization"]["available_slot_seconds"] == 14400.0
    assert direct["worker_utilization"]["utilization_pct"] == 75.0
    # Ensure fetch_sortie path also ran cleanly without error
    assert doc["sources"]["sortie"]["status"] == "ok"


def test_worker_slots_respect_min_of_max_agents_and_live_remote_workers():
    window = parse_since("1h", now=NOW)
    from workbench.metrics import SortieSnapshot, SourceStatus

    snap = SortieSnapshot(
        state={
            "running": [{"issue_identifier": "ONS-1", "worker": "w1", "started_at": iso_at(-1800)}],
            "config": {"agent": {"max_concurrent_agents": 6}},
            "workers": {
                "workers": [
                    {"id": "w1", "gone": False, "declaration": {"run_slots": 2}},
                    {"id": "w2", "gone": True, "declaration": {"run_slots": 4}},  # gone -> ignored
                ]
            },
        },
        runs=[],
        status=SourceStatus("sortie", "ok", True),
    )
    doc = compute_scorecard(window, sortie=snap).as_dict()
    wu = doc["worker_utilization"]
    assert wu["configured_max_agents"] == 6
    assert wu["worker_run_slots"] == 2
    assert wu["total_slots"] == 2
    assert wu["current_busy_slots"] == 1
    assert wu["current_free_slots"] == 1
    assert wu["utilization_pct"] == 25.0  # 1800 / (2 * 3600)


# ---------------------------------------------------------------------------
# 4. Choke-point ranking & queue starvation
# ---------------------------------------------------------------------------


def test_choke_point_ranking_queue_starvation_and_determinism(tmp_path: Path):
    window = parse_since("24h", now=NOW)
    sb = StoreBuilder(tmp_path / "starved-store", specs_for_covers=True)
    sb.plan([("c1", [])])
    sb.change(
        "c1",
        breakdown(
            deliverable("draft-1"),
            deliverable("draft-2"),
            deliverable("draft-3"),
        ),
    )
    store_snap = load_spec_store_snapshot(sb.root)

    from workbench.metrics import GitHubSnapshot, SortieSnapshot, SourceStatus

    sortie_snap = SortieSnapshot(
        state={
            "running": [],
            "retrying": [],
            "platform_faults": [],
            "config": {"agent": {"max_concurrent_agents": 3}},
        },
        runs=[
            {"dispatch_id": "r1", "issue_identifier": "ONS-FLAKY", "status": "failed", "started_at": iso_at(-3600), "completed_at": iso_at(-3300)},
            {"dispatch_id": "r2", "issue_identifier": "ONS-FLAKY", "status": "failed", "reaction_kind": "ci_failed", "started_at": iso_at(-3200), "completed_at": iso_at(-2900)},
            {"dispatch_id": "r3", "issue_identifier": "ONS-FLAKY", "status": "succeeded", "started_at": iso_at(-2800), "completed_at": iso_at(-2500)},
        ],
        status=SourceStatus("sortie", "ok", True),
    )
    gh_snap = GitHubSnapshot(
        pulls=[
            {
                "number": 5,
                "title": "ONS-FLAKY",
                "state": "closed",
                "head": {"ref": "sortie/ons-flaky", "sha": "sha5"},
                "created_at": iso_at(-3300),
                "updated_at": iso_at(-1000),
                "merged_at": iso_at(-1000),
            }
        ],
        check_runs_by_sha={
            "sha5": [
                {"name": "slow-integration", "status": "completed", "conclusion": "success", "started_at": iso_at(-2500), "completed_at": iso_at(-1300)},
                {"name": "fast-lint", "status": "completed", "conclusion": "success", "started_at": iso_at(-2500), "completed_at": iso_at(-2440)},
            ]
        },
        status=SourceStatus("github", "ok", True),
    )

    sc1 = compute_scorecard(window, sortie=sortie_snap, github=gh_snap, spec_store=store_snap, top=3)
    sc2 = compute_scorecard(window, sortie=sortie_snap, github=gh_snap, spec_store=store_snap, top=3)

    assert sc1.as_dict() == sc2.as_dict()
    cps = sc1.as_dict()["choke_points"]
    assert len(cps) == 3
    assert [cp["rank"] for cp in cps] == [1, 2, 3]
    # Scores strictly non-increasing
    scores = [cp["score"] for cp in cps]
    assert scores == sorted(scores, reverse=True)
    # Queue starvation must be detected (0 approved_ready, 3 unapproved, 3 free slots)
    assert any(cp["category"] == "queue_starvation" for cp in cps)
    assert sc1.as_dict()["queue_depth"]["approved_ready"] == 0
    assert sc1.as_dict()["queue_depth"]["unapproved"] == 3


# ---------------------------------------------------------------------------
# 5. Graceful degradation on missing / unreachable / broken optional sources
# ---------------------------------------------------------------------------


def test_graceful_degradation_optional_sources_omitted():
    sortie = FakeSortie()
    sortie.max_agents = 2
    sortie.runs = [
        {
            "dispatch_id": "d-1",
            "issue_identifier": "ONS-1",
            "rule_name": "implement",
            "status": "succeeded",
            "started_at": iso_at(-1200),
            "completed_at": iso_at(-600),
        }
    ]

    async def run():
        s_client = sortie.client()
        try:
            cfg = MetricsConfig(since="24h", sortie_url="http://sortie.test", sortie_token=sortie.token)
            return await collect_metrics(cfg, now=NOW, sortie_client=s_client)
        finally:
            await s_client.aclose()

    sc = asyncio.run(run())
    doc = sc.as_dict()

    assert doc["sources"]["sortie"]["available"] is True
    assert doc["sources"]["github"]["status"] == "skipped"
    assert doc["sources"]["github"]["available"] is False
    assert doc["sources"]["spec_store"]["status"] == "skipped"
    assert doc["sources"]["spec_store"]["available"] is False
    assert doc["sources"]["openobserve"]["status"] == "skipped"
    assert doc["sources"]["openobserve"]["available"] is False

    # Sortie-derived metrics still work
    assert doc["cycle_time"]["count"] == 1
    assert doc["cycle_time"]["median_seconds"] == 600.0
    assert doc["phase_split"]["build"]["median_seconds"] == 600.0
    assert doc["phase_split"]["ci"]["median_seconds"] is None
    assert doc["phase_split"]["ci"]["share_pct"] is None
    assert doc["phase_split"]["complete"] is False
    assert "ci" in doc["phase_split"]["missing_phases"]
    assert doc["queue_depth"]["approved_ready"] is None
    assert doc["queue_depth"]["unapproved"] is None
    assert doc["openobserve"] is None
    assert len(doc["warnings"]) == 3


def test_graceful_degradation_all_sources_unreachable_or_invalid(tmp_path: Path):
    sortie = FakeSortie()
    sortie.unreachable = True
    gh = FakeGitHubMetricsAPI()
    gh.unreachable = True
    oo = FakeOpenObserveAPI()
    oo.unreachable = True

    async def run():
        s_client = sortie.client()
        g_client = gh.client()
        o_client = oo.client()
        try:
            cfg = MetricsConfig(
                since="24h",
                sortie_url="http://sortie.test",
                sortie_token=sortie.token,
                repo="org/repo",
                github_token=gh.token,
                store_path=str(tmp_path / "does-not-exist"),
                openobserve_url="http://oo.test",
            )
            return await collect_metrics(
                cfg,
                now=NOW,
                sortie_client=s_client,
                github_client=g_client,
                openobserve_client=o_client,
            )
        finally:
            await s_client.aclose()
            await g_client.aclose()
            await o_client.aclose()

    sc = asyncio.run(run())
    doc = sc.as_dict()
    for name in ("sortie", "github", "spec_store", "openobserve"):
        assert doc["sources"][name]["status"] == "error"
        assert doc["sources"][name]["available"] is False
        assert doc["sources"][name]["warnings"]
    assert doc["worker_utilization"] is None
    assert doc["queue_depth"] is None
    assert doc["openobserve"] is None
    assert doc["cycle_time"]["count"] == 0
    assert doc["cycle_time"]["median_seconds"] is None
    # Terminal output renders without raising
    text = sc.render_terminal()
    assert "Warnings:" in text
    assert "unavailable" in text


def test_github_missing_token_and_bad_repo_and_actions_404():
    window = parse_since("24h", now=NOW)
    gh = FakeGitHubMetricsAPI()
    gh.actions_status_override = 404
    gh.pulls = [
        {
            "number": 7,
            "title": "ONS-7",
            "state": "closed",
            "head": {"ref": "sortie/ons-7", "sha": "sha7"},
            "created_at": iso_at(-1000),
            "updated_at": iso_at(-100),
            "merged_at": iso_at(-100),
        }
    ]
    gh.check_runs = {
        "sha7": [
            {"name": "test", "status": "completed", "conclusion": "success", "started_at": iso_at(-900), "completed_at": iso_at(-600)}
        ]
    }

    async def run():
        no_tok = await fetch_github(None, "org/repo", window, has_token=False)
        bad_repo = await fetch_github(None, "not-owner-slash-repo", window, has_token=True)
        client = gh.client()
        try:
            ok_without_actions = await fetch_github(client, "org/repo", window, has_token=True)
        finally:
            await client.aclose()
        return no_tok, bad_repo, ok_without_actions

    no_tok, bad_repo, ok_without_actions = asyncio.run(run())
    assert no_tok.status.status == "skipped"
    assert "token" in no_tok.status.warnings[0].lower()
    assert bad_repo.status.status == "error"
    assert "owner/repo" in bad_repo.status.warnings[0]
    # 404 on /actions/runs does not fail GitHub when /pulls + /check-runs succeeded
    assert ok_without_actions.status.status == "ok"
    assert ok_without_actions.status.available is True
    assert len(ok_without_actions.pulls) == 1


def test_openobserve_http_error_and_invalid_json():
    window = parse_since("24h", now=NOW)
    oo_err = FakeOpenObserveAPI()
    oo_err.status_code = 503
    oo_bad_json = FakeOpenObserveAPI()
    oo_bad_json.raw_text = "not json"

    async def run():
        c1, c2 = oo_err.client(), oo_bad_json.client()
        try:
            s1 = await fetch_openobserve("http://oo.test", window, client=c1)
            s2 = await fetch_openobserve("http://oo.test/api/x/_search", window, client=c2)
        finally:
            await c1.aclose()
            await c2.aclose()
        return s1, s2

    s1, s2 = asyncio.run(run())
    assert s1.status.status == "error" and s1.summary is None
    assert "503" in s1.status.warnings[0]
    assert s2.status.status == "error" and s2.summary is None
    assert "invalid JSON" in s2.status.warnings[0]

    # Direct payload summary handles list payloads cleanly
    summary = summarize_openobserve_payload([{"level": "error", "message": "boom"}])
    assert summary.total_hits == 1 and summary.error_count == 1


def test_sortie_partial_failure_state_down_runs_up():
    window = parse_since("24h", now=NOW)
    sortie = FakeSortie()
    sortie.state_down = True
    sortie.runs = [
        {
            "dispatch_id": "d-1",
            "issue_identifier": "ONS-1",
            "status": "succeeded",
            "started_at": iso_at(-900),
            "completed_at": iso_at(-300),
        }
    ]

    async def run():
        client = sortie.client()
        try:
            return await fetch_sortie(client, window, sortie_url="http://sortie.test")
        finally:
            await client.aclose()

    snap = asyncio.run(run())
    assert snap.status.status == "partial"
    assert snap.status.available is True
    assert len(snap.runs) == 1
    assert any("/api/v1/state" in w for w in snap.status.warnings)


def test_spec_store_invalid_plan_degrades_gracefully(tmp_path: Path):
    empty_dir = tmp_path / "broken-store"
    empty_dir.mkdir()
    snap = load_spec_store_snapshot(empty_dir)
    assert snap.status.status == "error"
    assert snap.status.available is False
    assert snap.status.warnings


# ---------------------------------------------------------------------------
# 6. JSON schema stability
# ---------------------------------------------------------------------------


def test_json_schema_stability():
    window = parse_since("24h", now=NOW)
    sc = compute_scorecard(window)
    raw = json.dumps(sc.as_dict(), indent=2)
    doc = json.loads(raw)

    expected_top_keys = {
        "schema_version",
        "generated_at",
        "window",
        "sources",
        "warnings",
        "cycle_time",
        "phase_split",
        "retry_rework",
        "worker_utilization",
        "queue_depth",
        "ci_jobs",
        "openobserve",
        "choke_points",
    }
    assert set(doc.keys()) == expected_top_keys
    assert set(doc["window"].keys()) == {"since", "start", "end", "duration_seconds"}
    assert set(doc["sources"].keys()) == {"sortie", "github", "spec_store", "openobserve"}
    for src in doc["sources"].values():
        assert set(src.keys()) == {"status", "available", "warnings", "details"}
    assert set(doc["cycle_time"].keys()) == {"count", "median_seconds", "p90_seconds", "min_seconds", "max_seconds"}
    assert set(doc["phase_split"].keys()) == {
        "complete",
        "missing_phases",
        "observed_total_median_seconds",
        "build",
        "ci",
        "review",
    }
    for phase_name in ("build", "ci", "review"):
        assert set(doc["phase_split"][phase_name].keys()) == {"sample_count", "median_seconds", "p90_seconds", "share_pct"}
    assert set(doc["retry_rework"].keys()) == {
        "total_runs",
        "completed_stories",
        "runs_per_completed_story",
        "succeeded_runs",
        "failed_runs",
        "stopped_runs",
        "ci_retry_runs",
        "succeeded_ratio",
        "failed_ratio",
        "stopped_ratio",
        "ci_retry_ratio",
        "retrying_now",
        "most_retried_stories",
    }


# ---------------------------------------------------------------------------
# 7. CLI argument parsing and subcommand execution
# ---------------------------------------------------------------------------


def test_cli_metrics_json_and_terminal_with_spec_store(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys):
    store = _build_sample_store(tmp_path)
    for key in (
        "WORKBENCH_SORTIE_URL",
        "WORKBENCH_SORTIE_TOKEN",
        "WORKBENCH_GITHUB_TOKEN",
        "WORKBENCH_GITHUB_REPO",
        "WORKBENCH_STORE",
        "WORKBENCH_OPENOBSERVE_URL",
    ):
        monkeypatch.delenv(key, raising=False)

    rc = cli.main(["metrics", "--since", "12h", "--store", str(store.root), "--json"])
    assert rc == 0
    out = capsys.readouterr().out
    doc = json.loads(out)
    assert doc["window"]["since"] == "12h"
    assert doc["sources"]["spec_store"]["status"] == "ok"
    assert doc["queue_depth"]["approved_ready"] == 5  # no Sortie faults/running -> ready-1, ready-2, fault-held, budget-held, running
    assert doc["queue_depth"]["blocked"] == 2  # dep-blocked, beta/b-change-blocked
    assert doc["queue_depth"]["unapproved"] == 2

    # Default human-readable terminal table mode
    rc_term = cli.main(["metrics", "--since", "7d", "--store", str(store.root)])
    assert rc_term == 0
    term_out = capsys.readouterr().out
    assert "Factory Throughput Scorecard (window: 7d" in term_out
    assert "approved_ready" in term_out


def test_cli_metrics_env_config_and_flag_override(monkeypatch: pytest.MonkeyPatch, capsys):
    captured: list[MetricsConfig] = []

    async def fake_collect(cfg: MetricsConfig, **_kw):
        captured.append(cfg)
        return compute_scorecard(parse_since(cfg.since, now=NOW))

    monkeypatch.setenv("WORKBENCH_SORTIE_URL", "http://env-sortie.test")
    monkeypatch.setenv("WORKBENCH_SORTIE_TOKEN", "env-sortie-tok")
    monkeypatch.setenv("WORKBENCH_GITHUB_TOKEN", "env-gh-tok")
    monkeypatch.setenv("WORKBENCH_OPENOBSERVE_URL", "http://env-oo.test")
    monkeypatch.setattr("workbench.metrics.collect_metrics", fake_collect)

    rc = cli.main(
        [
            "metrics",
            "--since",
            "2026-12-09T18:00:00Z",
            "--repo",
            "ortusnova/agentic-orchestration",
            "--top",
            "3",
            "--json",
        ]
    )
    assert rc == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload["window"]["since"] == "2026-12-09T18:00:00Z"
    assert len(captured) == 1
    cfg = captured[0]
    assert cfg.sortie_url == "http://env-sortie.test"
    assert cfg.sortie_token == "env-sortie-tok"
    assert cfg.github_token == "env-gh-tok"
    assert cfg.repo == "ortusnova/agentic-orchestration"
    assert cfg.openobserve_url == "http://env-oo.test"
    assert cfg.top == 3


def test_workflow_runs_fallback_and_review_stage_and_holds():
    sortie = FakeSortie()
    sortie.max_agents = 3
    sortie.park("ONS-PARKED", "waiting for operator decision", parked_at=iso_at(-1000))
    sortie.hold("ONS-HELD", "supervisor hold", "investigating", renewed_at=iso_at(-900), until=iso_at(900), expired=False)
    sortie.hold("ONS-EXPIRED", "old hold", "resolved", renewed_at=iso_at(-3600), until=iso_at(-1800), expired=True)
    sortie.runs = [
        {
            "dispatch_id": "d-b1",
            "issue_identifier": "ONS-10",
            "rule_name": "implement",
            "status": "succeeded",
            "started_at": iso_at(-3000),
            "completed_at": iso_at(-2400),
        },
        {
            "dispatch_id": "d-r1",
            "issue_identifier": "ONS-10",
            "rule_name": "criteria-review",
            "status": "succeeded",
            "started_at": iso_at(-2000),
            "completed_at": iso_at(-1700),
        },
    ]

    gh = FakeGitHubMetricsAPI()
    gh.pulls = [
        {
            "number": 20,
            "title": "ONS-10: workflow fallback",
            "state": "open",
            "head": {"ref": "sortie/ons-10", "sha": "sha20"},
            "created_at": iso_at(-2400),
            "updated_at": iso_at(-1500),
            "merged_at": None,
        }
    ]
    gh.check_runs = {"sha20": []}
    gh.workflow_runs = [
        {
            "id": 9001,
            "name": "ci-workflow",
            "head_sha": "sha20",
            "status": "completed",
            "conclusion": "success",
            "run_started_at": iso_at(-2400),
            "updated_at": iso_at(-2100),
        }
    ]

    oo = FakeOpenObserveAPI(hits=[])

    async def run():
        s_client = sortie.client()
        g_client = gh.client()
        o_client = oo.client()
        try:
            cfg = MetricsConfig(
                since="24h",
                sortie_url="http://sortie.test",
                sortie_token=sortie.token,
                repo="org/repo",
                github_token=gh.token,
                openobserve_url="http://oo.test",
                openobserve_user="admin",
                openobserve_password="pw",
            )
            return await collect_metrics(
                cfg,
                now=NOW,
                sortie_client=s_client,
                github_client=g_client,
                openobserve_client=o_client,
            )
        finally:
            await s_client.aclose()
            await g_client.aclose()
            await o_client.aclose()

    doc = asyncio.run(run()).as_dict()
    assert doc["phase_split"]["build"]["median_seconds"] == 600.0
    assert doc["phase_split"]["ci"]["median_seconds"] == 300.0
    assert doc["phase_split"]["review"]["median_seconds"] == 300.0
    assert doc["ci_jobs"][0]["name"] == "ci-workflow"
    # Active hold and park counted; expired hold ignored
    qd = doc["queue_depth"]
    assert qd["blocked"] == 2
    assert qd["blocked_breakdown"]["parked"] == 1
    assert qd["blocked_breakdown"]["holds"] == 1
    # Basic auth header sent to OpenObserve
    assert len(oo.requests) == 1
    assert (oo.requests[0]["authorization"] or "").startswith("Basic ")


@pytest.mark.parametrize(
    "bad_args",
    [
        ["metrics", "--since", "not-a-duration"],
        ["metrics", "--since", "999999999d"],
        ["metrics", "--top", "0"],
        ["metrics", "--run-limit", "0"],
    ],
)
def test_cli_metrics_rejects_invalid_flags(bad_args: list[str], capsys):
    rc = cli.main(bad_args)
    assert rc == 2
    err = capsys.readouterr().err
    assert "workbench: metrics:" in err


def test_sortie_runs_pagination_and_limit_200_cap():
    window = parse_since("24h", now=NOW)
    all_runs = [
        {
            "run_id": 1000 - i,
            "dispatch_id": f"d-{i}",
            "issue_identifier": f"ONS-{i % 10}",
            "rule_name": "implement",
            "status": "succeeded",
            "started_at": iso_at(-3600 + i),
            "completed_at": iso_at(-3500 + i),
        }
        for i in range(250)
    ]
    seen_limits: list[int] = []

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/api/v1/state":
            return httpx.Response(
                200,
                json={"running": [], "retrying": [], "platform_faults": [], "config": {"agent": {"max_concurrent_agents": 4}}},
            )
        if request.url.path == "/api/v1/runs":
            lim = int(request.url.params.get("limit") or 50)
            seen_limits.append(lim)
            if lim < 1 or lim > 200:
                return httpx.Response(
                    400,
                    json={"error": {"code": "invalid_parameter", "message": 'parameter "limit" must be an integer from 1 to 200'}},
                )
            cursor = request.url.params.get("cursor")
            offset = int(cursor) if cursor else 0
            page = all_runs[offset : offset + lim]
            next_off = offset + len(page)
            next_cursor = str(next_off) if next_off < len(all_runs) else None
            return httpx.Response(200, json={"runs": page, "next_cursor": next_cursor})
        return httpx.Response(404, json={})

    async def run():
        client = SortieClient("http://sortie.test", "tok", transport=httpx.MockTransport(handler))
        try:
            full = await fetch_sortie(client, window, sortie_url="http://sortie.test", run_limit=500)
            capped = await fetch_sortie(client, window, sortie_url="http://sortie.test", run_limit=220)
            return full, capped
        finally:
            await client.aclose()

    full, capped = asyncio.run(run())
    assert seen_limits == [200, 200, 200, 20]
    assert full.status.status == "ok"
    assert len(full.runs) == 250
    assert full.status.details.get("truncated") is None

    assert capped.status.status == "partial"
    assert len(capped.runs) == 220
    assert capped.status.details["truncated"] is True
    assert any("--run-limit=220" in w for w in capped.status.warnings)


def test_sortie_real_statuses_ci_failed_and_label_fix_classification():
    window = parse_since("24h", now=NOW)
    snap = SortieSnapshot(
        state={"running": [], "retrying": [], "config": {"agent": {"max_concurrent_agents": 2}}},
        runs=[
            # Build run succeeded
            {
                "run_id": 1,
                "dispatch_id": "d-1",
                "issue_identifier": "ONS-1",
                "rule_name": "implement",
                "status": "succeeded",
                "started_at": iso_at(-3600),
                "completed_at": iso_at(-3000),
            },
            # Two Sortie ci_failed verdict rows in the same second with empty dispatch_id -> unique by run_id
            {
                "run_id": 2,
                "dispatch_id": "",
                "issue_identifier": "ONS-1",
                "status": "ci_failed",
                "error": "CI checks failed on ref main",
                "started_at": iso_at(-2900),
                "completed_at": iso_at(-2900),
            },
            {
                "run_id": 3,
                "dispatch_id": "",
                "issue_identifier": "ONS-1",
                "status": "ci_failed",
                "error": "CI checks failed on ref main",
                "started_at": iso_at(-2900),
                "completed_at": iso_at(-2900),
            },
            # Real CI reaction run (reaction_kind == "ci")
            {
                "run_id": 4,
                "dispatch_id": "d-2",
                "issue_identifier": "ONS-1",
                "reaction_kind": "ci",
                "status": "succeeded",
                "started_at": iso_at(-2800),
                "completed_at": iso_at(-2500),
            },
            # Review label-fix reaction run must NOT count as a CI retry
            {
                "run_id": 5,
                "dispatch_id": "d-3",
                "issue_identifier": "ONS-2",
                "reaction_kind": "label-fix",
                "rule_name": "hotfix",
                "status": "needs_person",
                "started_at": iso_at(-2400),
                "completed_at": iso_at(-2100),
            },
            # Budget & usage stops map to stopped_runs
            {
                "run_id": 6,
                "dispatch_id": "d-4",
                "issue_identifier": "ONS-3",
                "rule_name": "implement",
                "status": "budget_stopped",
                "started_at": iso_at(-2000),
                "completed_at": iso_at(-1800),
            },
            {
                "run_id": 7,
                "dispatch_id": "d-5",
                "issue_identifier": "ONS-4",
                "rule_name": "implement",
                "status": "usage_limited",
                "started_at": iso_at(-1700),
                "completed_at": iso_at(-1500),
            },
        ],
        status=SourceStatus("sortie", "ok", True),
    )

    doc = compute_scorecard(window, sortie=snap).as_dict()
    rr = doc["retry_rework"]
    assert rr["total_runs"] == 7
    assert rr["succeeded_runs"] == 2
    assert rr["failed_runs"] == 2  # both ci_failed rows counted uniquely
    assert rr["stopped_runs"] == 3  # needs_person, budget_stopped, usage_limited
    assert rr["ci_retry_runs"] == 1  # only d-2 (reaction_kind="ci"), NOT ci_failed or label-fix/hotfix


def test_sortie_issue_outcome_pr_mapping_and_open_pr_not_completed(tmp_path: Path):
    window = parse_since("24h", now=NOW)
    sb = StoreBuilder(tmp_path / "store", specs_for_covers=True)
    sb.plan([("feat", [])])
    sb.change(
        "feat",
        breakdown(
            deliverable("story-x"),
            deliverable("story-y"),
            status="approved",
        ),
    )
    store_snap = load_spec_store_snapshot(sb.root)

    sortie_snap = SortieSnapshot(
        state={
            "running": [],
            "retrying": [],
            "pending_reactions": [
                {
                    "issue_identifier": "ON-4",
                    "kind": "ci",
                    "pull_request": {"number": 40, "repository": "org/repo", "branch": "sortie/feat--story-y"},
                }
            ],
            "config": {"agent": {"max_concurrent_agents": 2}},
        },
        runs=[
            # Merged story mapped via Sortie issue_outcome.pull_request (different identifier from branch!)
            {
                "run_id": 10,
                "dispatch_id": "d-42",
                "issue_identifier": "ON-42",
                "rule_name": "implement",
                "status": "succeeded",
                "started_at": iso_at(-3600),
                "completed_at": iso_at(-3000),
                "issue_outcome": {
                    "kind": "merged",
                    "observed_at": iso_at(-1800),
                    "pull_request": {"number": 42, "repository": "org/repo"},
                },
            },
            # Open story with succeeded build run + open PR #40 -> NOT completed!
            {
                "run_id": 11,
                "dispatch_id": "d-4",
                "issue_identifier": "ON-4",
                "rule_name": "implement",
                "status": "succeeded",
                "started_at": iso_at(-1500),
                "completed_at": iso_at(-1000),
            },
        ],
        status=SourceStatus("sortie", "ok", True),
    )
    gh_snap = GitHubSnapshot(
        pulls=[
            {
                "number": 42,
                "title": "feat: story-x",
                "state": "closed",
                "head": {"ref": "sortie/feat--story-x", "sha": "sha42"},
                "created_at": iso_at(-3000),
                "updated_at": iso_at(-1800),
                "merged_at": iso_at(-1800),
            },
            {
                "number": 40,
                "title": "ON-40: unrelated numeric prefix shouldn't steal ON-4",
                "state": "open",
                "head": {"ref": "sortie/feat--story-y", "sha": "sha40"},
                "created_at": iso_at(-1000),
                "updated_at": iso_at(-500),
                "merged_at": None,
            },
        ],
        status=SourceStatus("github", "ok", True),
    )

    doc = compute_scorecard(window, sortie=sortie_snap, github=gh_snap, spec_store=store_snap).as_dict()
    # Only ON-42 completed; ON-4 has an open PR & pending_reaction so it's not counted as completed
    assert doc["cycle_time"]["count"] == 1
    assert doc["cycle_time"]["median_seconds"] == 1800.0
    # feat/story-x was matched via branch norm on merged PR #42 and excluded from approved_ready
    assert doc["queue_depth"]["approved_ready"] == 1

    # Also verify Sortie-only (without GitHub) uses issue_outcome.observed_at for merged completion!
    doc_no_gh = compute_scorecard(window, sortie=sortie_snap, spec_store=store_snap).as_dict()
    assert doc_no_gh["cycle_time"]["count"] == 1
    assert doc_no_gh["cycle_time"]["median_seconds"] == 1800.0
    assert doc_no_gh["queue_depth"]["approved_ready"] == 2


def test_github_pagination_skipped_checks_and_repo_autodiscovery():
    page1_pulls = [
        {
            "number": 200 + i,
            "title": f"PR {i}",
            "state": "closed",
            "head": {"ref": f"sortie/s-{i}", "sha": f"sha-{i}"},
            "created_at": iso_at(-4000),
            "updated_at": iso_at(-3000),
            "merged_at": None,
        }
        for i in range(100)
    ]
    page2_pulls = [
        {
            "number": 301,
            "title": "ONS-301",
            "state": "closed",
            "head": {"ref": "sortie/ons-301", "sha": "sha-301"},
            "created_at": iso_at(-2000),
            "updated_at": iso_at(-1000),
            "merged_at": iso_at(-1000),
        }
    ]
    pull_pages_seen: list[str] = []

    def gh_handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path == "/repos/org/auto-repo/pulls":
            page = request.url.params.get("page", "1")
            pull_pages_seen.append(page)
            return httpx.Response(200, json=page1_pulls if page == "1" else page2_pulls)
        if path.startswith("/repos/org/auto-repo/commits/") and path.endswith("/check-runs"):
            sha = path.split("/")[-2]
            if sha == "sha-301":
                return httpx.Response(
                    200,
                    json={
                        "check_runs": [
                            {"name": "real-test", "status": "completed", "conclusion": "success", "started_at": iso_at(-1500), "completed_at": iso_at(-1200)},
                            {"name": "skipped-job", "status": "completed", "conclusion": "skipped", "started_at": iso_at(-1500), "completed_at": iso_at(-1500)},
                        ]
                    },
                )
            return httpx.Response(200, json={"check_runs": []})
        if path == "/repos/org/auto-repo/actions/runs":
            return httpx.Response(
                200,
                json={
                    "workflow_runs": [
                        {
                            "id": 1,
                            "name": "still-running",
                            "head_sha": "sha-999",
                            "status": "in_progress",
                            "conclusion": None,
                            "run_started_at": iso_at(-1000),
                            "updated_at": iso_at(-100),
                        }
                    ]
                },
            )
        return httpx.Response(404, json={})

    sortie = FakeSortie()
    sortie.extra_state["pulls"] = [{"number": 301, "issue_identifier": "ONS-301", "repository": "org/auto-repo"}]
    sortie.runs = [
        {
            "dispatch_id": "d-301",
            "issue_identifier": "ONS-301",
            "status": "succeeded",
            "started_at": iso_at(-2400),
            "completed_at": iso_at(-1800),
        }
    ]

    async def run():
        s_client = sortie.client()
        g_client = GitHubClient("https://github.test", "tok", transport=httpx.MockTransport(gh_handler))
        try:
            cfg = MetricsConfig(since="24h", sortie_url="http://sortie.test", sortie_token=sortie.token)
            return await collect_metrics(cfg, now=NOW, sortie_client=s_client, github_client=g_client)
        finally:
            await s_client.aclose()
            await g_client.aclose()

    doc = asyncio.run(run()).as_dict()
    assert pull_pages_seen == ["1", "2"]
    assert doc["sources"]["github"]["available"] is True
    assert doc["sources"]["github"]["details"]["repo"] == "org/auto-repo"
    # Skipped check-run and in_progress workflow must be excluded from ci_jobs
    assert [j["name"] for j in doc["ci_jobs"]] == ["real-test"]


def test_edge_cases_empty_timestamps_hygiene_and_signed_store_warning(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys):
    # 1. Token repr hygiene and URL credential scrubbing
    cfg = MetricsConfig(
        sortie_url="https://user:supersecret@sortie.test:8080",
        sortie_token="tok-sortie",
        github_token="tok-gh",
        openobserve_password="oo-pw",
        openobserve_token="oo-tok",
    )
    cfg_repr = repr(cfg)
    for secret in ("tok-sortie", "tok-gh", "oo-pw", "oo-tok"):
        assert secret not in cfg_repr

    window = parse_since("24h", now=NOW)
    sortie = FakeSortie()
    sortie.max_agents = 0  # invalid/zero slots -> no division by zero
    sortie.platform_fault("pf-nl", ["ONS-1"], "line1\nline2")
    sortie.runs = []

    oo = FakeOpenObserveAPI(hits=[])

    async def run():
        s_client = sortie.client()
        o_client = oo.client()
        try:
            s_snap = await fetch_sortie(s_client, window, sortie_url="https://u:supersecret@sortie.test")
            o_snap = await fetch_openobserve("https://adm:oonewssecret@oo.test", window, client=o_client)
            return s_snap, o_snap
        finally:
            await s_client.aclose()
            await o_client.aclose()

    s_snap, o_snap = asyncio.run(run())
    # Empty runs + 0 max_agents degrades gracefully with zero NaN/div-by-zero
    empty_sc = compute_scorecard(window, sortie=s_snap, openobserve=o_snap)
    empty_doc = empty_sc.as_dict()
    assert empty_doc["sources"]["sortie"]["details"]["url"] == "https://sortie.test"
    assert empty_doc["sources"]["openobserve"]["details"]["url"] == "https://oo.test"
    dumped = json.dumps(empty_doc, allow_nan=False)
    assert "supersecret" not in dumped
    assert "oonewssecret" not in dumped
    assert empty_doc["retry_rework"]["total_runs"] == 0
    assert empty_doc["worker_utilization"]["utilization_pct"] is None
    assert "line1 line2" in empty_sc.render_terminal()

    # Malformed / Go-zero / inverted / missing started_at timestamps handled cleanly
    bad_ts_snap = SortieSnapshot(
        state=s_snap.state,
        runs=[
            {"dispatch_id": "d-bad-ts", "issue_identifier": "ONS-BAD", "started_at": "0001-01-01T00:00:00Z", "completed_at": "invalid"},
            {"dispatch_id": "d-inv", "issue_identifier": "ONS-INV", "status": "succeeded", "started_at": iso_at(-100), "completed_at": iso_at(-200)},
            {"dispatch_id": "d-no-start", "issue_identifier": "ONS-NOSTART", "status": "failed", "started_at": None, "completed_at": iso_at(-50)},
            {"run_id": 99, "dispatch_id": "", "issue_identifier": "ONS-CIFAIL", "status": "ci_failed", "started_at": iso_at(-300), "completed_at": iso_at(-100)},
        ],
        status=s_snap.status,
    )
    bad_doc = compute_scorecard(window, sortie=bad_ts_snap, openobserve=o_snap).as_dict()
    assert bad_doc["retry_rework"]["total_runs"] == 3  # d-inv, d-no-start, and ci_failed verdict (d-bad-ts ignored)
    assert bad_doc["retry_rework"]["failed_runs"] == 2
    assert bad_doc["worker_utilization"]["active_run_seconds"] == 0.0

    # 2. Signed spec store without root key emits explicit warning, and PLANLIB_ROOT_KEY env is honored
    sb = StoreBuilder(tmp_path / "signed-store", specs_for_covers=True)
    sb.plan([("chg", [])])
    sb.change("chg", breakdown(deliverable("s1")))
    schema_dir = sb.root / "openspec" / "schemas" / "planning"
    (schema_dir / "decision.schema.json").write_text(
        json.dumps(
            {
                "$schema": "https://json-schema.org/draft/2020-12/schema",
                "type": "object",
                "required": ["schema_version"],
                "properties": {"schema_version": {"const": 1}},
            }
        )
    )
    dec_dir = sb.root / "openspec" / "decisions"
    dec_dir.mkdir(parents=True)
    (dec_dir / "20261210T000000Z-approve-chg--s1.yaml").write_text("schema_version: 1\n")
    subprocess.run(["git", "-C", str(sb.root), "init", "-q"], check=True)
    subprocess.run(["git", "-C", str(sb.root), "config", "user.email", "test@example.com"], check=True)
    subprocess.run(["git", "-C", str(sb.root), "config", "user.name", "Test"], check=True)
    subprocess.run(["git", "-C", str(sb.root), "add", "."], check=True)
    subprocess.run(["git", "-C", str(sb.root), "commit", "-q", "-m", "init"], check=True)

    snap_no_key = load_spec_store_snapshot(sb.root)
    assert snap_no_key.signed is True
    assert any("WORKBENCH_PLAN_ROOT_KEY" in w for w in snap_no_key.status.warnings)

    captured: list[MetricsConfig] = []

    async def fake_collect(mcfg: MetricsConfig, **_kw):
        captured.append(mcfg)
        return compute_scorecard(parse_since(mcfg.since, now=NOW))

    monkeypatch.delenv("WORKBENCH_PLAN_ROOT_KEY", raising=False)
    monkeypatch.setenv("PLANLIB_ROOT_KEY", "SHA256:test-root-key")
    monkeypatch.setattr("workbench.metrics.collect_metrics", fake_collect)
    rc = cli.main(["metrics", "--json"])
    assert rc == 0
    capsys.readouterr()
    assert captured[0].plan_root_key == "SHA256:test-root-key"
