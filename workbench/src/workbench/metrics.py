"""Factory throughput and bottleneck scorecard (`workbench metrics`).

Aggregates four sources over a configurable ``--since`` window into a single
deterministic bottleneck scorecard in terminal-table and ``--json`` formats:

1. Sortie state and finished run history (``/api/v1/state`` and ``/api/v1/runs``
   via :class:`workbench.sortie.SortieClient`);
2. GitHub pull requests, commit check runs, and workflow runs (via
   :class:`workbench.delivery.GitHubClient`);
3. Optional spec-store queue depth (``--store`` via ``planlib``);
4. Optional OpenObserve log/telemetry summary (``--openobserve-url``).

Missing or unreachable optional sources degrade gracefully: unavailable
sections report ``None`` (JSON ``null``) alongside explicit per-source status
and warnings rather than crashing the command.
"""

from __future__ import annotations

import asyncio
import math
import re
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from urllib.parse import quote, urlsplit, urlunsplit

import httpx

from planlib.checks import lineage_end, replacements, resolve_ref
from planlib.decisions import read_decisions
from planlib.errors import PlanLoadError
from planlib.schemas import Schemas
from planlib.state import APPROVED, CANCELLED, DELIVERED, RETIRED, Facts, story_states
from planlib.store import load_store

from .delivery import GitHubClient, GitHubError
from .egress import (
    ACPGatewayClient,
    EgressClient,
    EgressError,
    _as_int,
    _as_opt_float,
    aggregate_subscription_quota_pct,
    extract_billing_modes,
    extract_subscription_quotas,
    format_billing_usage,
    format_quota_status,
    format_tokens,
    merge_billing_modes,
    normalize_billing_mode,
)
from .faults import faults_of
from .fleet import phase_of
from .sortie import SortieClient, SortieError

SCHEMA_VERSION = 1

_DURATION_PART = re.compile(r"(\d+(?:\.\d+)?)([wdhms])", re.IGNORECASE)
_DURATION_FULL = re.compile(r"^(?:(\d+(?:\.\d+)?)([wdhms]))+$", re.IGNORECASE)
_UNIT_SECONDS = {
    "s": 1.0,
    "m": 60.0,
    "h": 3600.0,
    "d": 86400.0,
    "w": 604800.0,
}

_FAILED_STATUSES = frozenset({"failed", "ci_failed", "error", "errored", "timed_out", "timeout"})
_STOPPED_STATUSES = frozenset(
    {
        "stopped",
        "needs_person",
        "budget_stopped",
        "usage_limited",
        "canceled",
        "cancelled",
        "killed",
        "aborted",
        "interrupted",
    }
)
_SUCCEEDED_STATUSES = frozenset({"succeeded", "success", "completed", "done"})
_CI_RETRY_TOKENS = ("ci", "check", "workflow", "recheck")

# Sortie GET /api/v1/runs enforces 1 <= limit <= 200.
_SORTIE_MAX_RUNS_PAGE = 200

# Maximum pull requests per window for which commit check-runs are queried.
_MAX_PR_CHECK_LOOKUPS = 50
_MAX_GITHUB_PULL_PAGES = 5


# ---------------------------------------------------------------------------
# Time window & timestamp utilities
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class TimeWindow:
    """UTC time window ``[start, end]`` over which scorecard metrics are computed."""

    since_spec: str
    start: datetime
    end: datetime

    @property
    def start_ts(self) -> float:
        return self.start.timestamp()

    @property
    def end_ts(self) -> float:
        return self.end.timestamp()

    @property
    def duration_seconds(self) -> float:
        return max(0.0, self.end_ts - self.start_ts)

    @property
    def start_iso(self) -> str:
        return format_iso(self.start)

    @property
    def end_iso(self) -> str:
        return format_iso(self.end)

    def as_dict(self) -> dict[str, Any]:
        return {
            "since": self.since_spec,
            "start": self.start_iso,
            "end": self.end_iso,
            "duration_seconds": round(self.duration_seconds, 3),
        }


def format_iso(dt: datetime) -> str:
    """Format a datetime as UTC RFC3339 with trailing ``Z``."""
    utc = dt.astimezone(UTC)
    if utc.microsecond:
        return utc.isoformat().replace("+00:00", "Z")
    return utc.strftime("%Y-%m-%dT%H:%M:%SZ")


def parse_timestamp(value: Any) -> float | None:
    """Parse an RFC3339/ISO-8601 timestamp into UTC Unix seconds, or None.

    Treats Go's zero time (year <= 1) and non-positive epochs as absent.
    """
    if isinstance(value, datetime):
        dt = value if value.tzinfo is not None else value.replace(tzinfo=UTC)
        ts = dt.timestamp()
        return ts if ts > 0 else None
    if not isinstance(value, str):
        return None
    raw = value.strip()
    if not raw:
        return None
    try:
        dt = datetime.fromisoformat(raw)
    except ValueError:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=UTC)
    ts = dt.timestamp()
    return ts if ts > 0 else None


def parse_since(spec: str, now: datetime | None = None) -> TimeWindow:
    """Parse ``--since`` as a relative duration (e.g. ``12h``, ``24h``, ``7d``,
    ``1d12h``) or an RFC3339 timestamp with timezone (e.g. ``2026-12-09T00:00:00Z``).

    Raises :class:`ValueError` for invalid syntax, non-positive durations, or
    timestamps that are not earlier than ``now``.
    """
    raw = (spec or "").strip()
    if not raw:
        raise ValueError("--since must not be empty")
    end = (now or datetime.now(UTC).replace(microsecond=0)).astimezone(UTC)

    if _DURATION_FULL.match(raw):
        total_seconds = 0.0
        for amount_str, unit in _DURATION_PART.findall(raw):
            amount = float(amount_str)
            total_seconds += amount * _UNIT_SECONDS[unit.lower()]
        if not math.isfinite(total_seconds) or total_seconds <= 0:
            raise ValueError(f"--since duration must be positive: {spec!r}")
        try:
            start = end - timedelta(seconds=total_seconds)
        except OverflowError as exc:
            raise ValueError(f"--since duration is out of range: {spec!r}") from exc
        return TimeWindow(since_spec=raw, start=start, end=end)

    try:
        dt = datetime.fromisoformat(raw)
    except ValueError as exc:
        raise ValueError(
            f"invalid --since value {spec!r}: expected a duration like 12h/24h/7d or an RFC3339 timestamp"
        ) from exc
    if dt.tzinfo is None:
        raise ValueError(
            f"invalid --since timestamp {spec!r}: RFC3339 timestamps must include a timezone (e.g. Z or +00:00)"
        )
    start = dt.astimezone(UTC)
    if start >= end:
        raise ValueError(f"--since timestamp {spec!r} must be earlier than current time {format_iso(end)}")
    return TimeWindow(since_spec=raw, start=start, end=end)


def percentile(values: Sequence[float], p: float) -> float | None:
    """Compute the ``p``-th percentile (0..100) via linear interpolation."""
    ordered = sorted(float(v) for v in values if isinstance(v, (int, float)) and not isinstance(v, bool) and math.isfinite(v))
    if not ordered:
        return None
    if len(ordered) == 1:
        return ordered[0]
    clamped = min(max(float(p), 0.0), 100.0)
    rank = (clamped / 100.0) * (len(ordered) - 1)
    lo = math.floor(rank)
    hi = math.ceil(rank)
    if lo == hi:
        return ordered[lo]
    return ordered[lo] + (ordered[hi] - ordered[lo]) * (rank - lo)


def clip_interval(start: float, end: float, window_start: float, window_end: float) -> float:
    """Overlap duration in seconds between ``[start, end]`` and ``[window_start, window_end]``."""
    lo = max(start, window_start)
    hi = min(end, window_end)
    return max(0.0, hi - lo)


def merge_intervals(intervals: Iterable[tuple[float, float]]) -> float:
    """Total union duration in seconds of possibly overlapping ``[start, end]`` intervals."""
    clean = sorted((s, e) for s, e in intervals if math.isfinite(s) and math.isfinite(e) and e > s)
    if not clean:
        return 0.0
    total = 0.0
    cur_s, cur_e = clean[0]
    for s, e in clean[1:]:
        if s <= cur_e:
            cur_e = max(cur_e, e)
        else:
            total += cur_e - cur_s
            cur_s, cur_e = s, e
    total += cur_e - cur_s
    return total


def format_duration(seconds: float | None) -> str:
    """Format seconds as a concise human-readable duration (e.g. ``14m 20s``, ``2h 05m``)."""
    if seconds is None or not math.isfinite(seconds):
        return "n/a"
    total = max(0, round(seconds))
    if total < 60:
        return f"{total}s"
    mins, secs = divmod(total, 60)
    if mins < 60:
        return f"{mins}m {secs:02d}s"
    hours, mins = divmod(mins, 60)
    if hours < 24:
        return f"{hours}h {mins:02d}m"
    days, hours = divmod(hours, 24)
    return f"{days}d {hours:02d}h"


def _round_opt(value: float | None, digits: int = 2) -> float | None:
    if value is None or not math.isfinite(value):
        return None
    return round(value, digits)


def _norm_key(value: str | None) -> str:
    """Normalize a story/branch identifier for fuzzy cross-source matching."""
    if not value:
        return ""
    s = value.strip().lower()
    s = s.replace("/", "--").replace("_", "-")
    return re.sub(r"[^a-z0-9-]+", "-", s).strip("-")


def _sanitize_url(raw_url: str) -> str:
    """Strip embedded userinfo credentials from a URL before placing it in reports."""
    cleaned = (raw_url or "").strip()
    if not cleaned:
        return ""
    try:
        parts = urlsplit(cleaned)
    except ValueError:
        return cleaned
    if parts.username is None and parts.password is None:
        return cleaned
    host = parts.hostname or ""
    if ":" in host and not host.startswith("["):
        host = f"[{host}]"
    netloc = f"{host}:{parts.port}" if parts.port is not None else host
    return urlunsplit((parts.scheme, netloc, parts.path, parts.query, ""))


# ---------------------------------------------------------------------------
# Configuration & data source models
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class MetricsConfig:
    """Runtime inputs for collecting a factory throughput scorecard."""

    since: str = "24h"
    sortie_url: str = ""
    sortie_token: str = field(default="", repr=False)
    repo: str = ""
    github_token: str = field(default="", repr=False)
    github_api_url: str = "https://api.github.com"
    store_path: str = ""
    plan_root_key: str = ""
    openobserve_url: str = ""
    openobserve_org: str = "default"
    openobserve_stream: str = "default"
    openobserve_user: str = ""
    openobserve_password: str = field(default="", repr=False)
    openobserve_token: str = field(default="", repr=False)
    egress_url: str = ""
    egress_token: str = field(default="", repr=False)
    acp_gateway_url: str = ""
    acp_gateway_token: str = field(default="", repr=False)
    branch_prefix: str = "sortie/"
    run_limit: int = 500
    top: int = 5


@dataclass
class SourceStatus:
    """Availability and diagnostics for one data source."""

    name: str
    status: str  # "ok" | "partial" | "skipped" | "error"
    available: bool
    warnings: list[str] = field(default_factory=list)
    details: dict[str, Any] = field(default_factory=dict)

    def as_dict(self) -> dict[str, Any]:
        return {
            "status": self.status,
            "available": self.available,
            "warnings": list(self.warnings),
            "details": dict(self.details),
        }


@dataclass
class SortieSnapshot:
    state: dict[str, Any] | None = None
    runs: list[dict[str, Any]] = field(default_factory=list)
    status: SourceStatus = field(default_factory=lambda: SourceStatus("sortie", "skipped", False))


@dataclass
class GitHubSnapshot:
    pulls: list[dict[str, Any]] = field(default_factory=list)
    check_runs_by_sha: dict[str, list[dict[str, Any]]] = field(default_factory=dict)
    workflow_runs: list[dict[str, Any]] = field(default_factory=list)
    status: SourceStatus = field(default_factory=lambda: SourceStatus("github", "skipped", False))


@dataclass
class SpecStoreStory:
    plan_key: str
    change: str
    story_id: str
    state: str  # "approved" | "draft" | "needs_revision" | "delivered" | "cancelled" | "retired"
    dependencies: list[str] = field(default_factory=list)
    change_dependencies: list[str] = field(default_factory=list)


@dataclass
class SpecStoreSnapshot:
    stories: list[SpecStoreStory] = field(default_factory=list)
    signed: bool = False
    status: SourceStatus = field(default_factory=lambda: SourceStatus("spec_store", "skipped", False))


@dataclass
class OpenObserveSummary:
    total_hits: int
    error_count: int
    warn_count: int
    deferral_count: int
    deferrals_by_reason: dict[str, int] = field(default_factory=dict)
    top_errors: list[dict[str, Any]] = field(default_factory=list)
    by_service: dict[str, int] = field(default_factory=dict)

    def as_dict(self) -> dict[str, Any]:
        return {
            "total_hits": self.total_hits,
            "error_count": self.error_count,
            "warn_count": self.warn_count,
            "deferral_count": self.deferral_count,
            "deferrals_by_reason": dict(self.deferrals_by_reason),
            "top_errors": list(self.top_errors),
            "by_service": dict(self.by_service),
        }


@dataclass
class OpenObserveSnapshot:
    summary: OpenObserveSummary | None = None
    status: SourceStatus = field(default_factory=lambda: SourceStatus("openobserve", "skipped", False))


@dataclass
class EgressSnapshot:
    usage: dict[str, Any] | None = None
    subscription_quotas: list[dict[str, Any]] = field(default_factory=list)
    billing_modes: dict[str, dict[str, Any]] = field(default_factory=dict)
    status: SourceStatus = field(default_factory=lambda: SourceStatus("egress", "skipped", False))


@dataclass
class ACPGatewaySnapshot:
    payload: dict[str, Any] | None = None
    breaker: dict[str, Any] | None = None
    subscription_quotas: list[dict[str, Any]] = field(default_factory=list)
    billing_modes: dict[str, dict[str, Any]] = field(default_factory=dict)
    status: SourceStatus = field(default_factory=lambda: SourceStatus("acp_gateway", "skipped", False))


@dataclass(frozen=True)
class ChokePoint:
    rank: int
    category: str
    severity: str
    score: float
    subject: str
    summary: str
    metric: str
    details: dict[str, Any] = field(default_factory=dict)

    def as_dict(self) -> dict[str, Any]:
        return {
            "rank": self.rank,
            "category": self.category,
            "severity": self.severity,
            "score": round(self.score, 2),
            "subject": self.subject,
            "summary": self.summary,
            "metric": self.metric,
            "details": dict(self.details),
        }


# ---------------------------------------------------------------------------
# Source collectors (each degrades gracefully and never raises to caller)
# ---------------------------------------------------------------------------


async def fetch_sortie(
    client: SortieClient | None,
    window: TimeWindow,
    *,
    sortie_url: str = "",
    run_limit: int = 500,
) -> SortieSnapshot:
    """Read ``/api/v1/state`` and ``/api/v1/runs`` via :class:`SortieClient`."""
    if client is None:
        return SortieSnapshot(
            status=SourceStatus(
                name="sortie",
                status="skipped",
                available=False,
                warnings=["Sortie URL not configured (pass --sortie-url or set WORKBENCH_SORTIE_URL)"],
            )
        )

    warnings: list[str] = []
    state: dict[str, Any] | None = None
    runs: list[dict[str, Any]] = []
    state_ok = False
    runs_ok = False

    try:
        raw_state = await client.state()
        if isinstance(raw_state, dict):
            state = raw_state
            state_ok = True
        else:
            warnings.append("Sortie /api/v1/state returned a non-object payload")
    except SortieError as exc:
        warnings.append(f"Sortie /api/v1/state failed: {exc}")
    except Exception as exc:  # noqa: BLE001 - defensive guard
        warnings.append(f"Sortie /api/v1/state unexpected error: {exc}")

    target_limit = max(1, run_limit)
    cursor: str | None = None
    seen_cursors: set[str] = set()
    truncated = False
    try:
        while len(runs) < target_limit:
            page_limit = min(_SORTIE_MAX_RUNS_PAGE, target_limit - len(runs))
            if cursor:
                raw_runs = await client.runs(since=window.start_iso, limit=page_limit, cursor=cursor)
            else:
                raw_runs = await client.runs(since=window.start_iso, limit=page_limit)
            if not isinstance(raw_runs, dict) or not isinstance(raw_runs.get("runs"), list):
                if not runs_ok:
                    warnings.append("Sortie /api/v1/runs returned a malformed payload")
                else:
                    warnings.append("Sortie /api/v1/runs pagination returned a malformed payload")
                break
            page = [r for r in raw_runs["runs"] if isinstance(r, dict)]
            runs.extend(page)
            runs_ok = True
            next_cursor_raw = raw_runs.get("next_cursor")
            next_cursor = str(next_cursor_raw).strip() if next_cursor_raw else ""
            if not next_cursor or not page or next_cursor in seen_cursors:
                break
            if len(runs) >= target_limit:
                truncated = True
                break
            seen_cursors.add(next_cursor)
            cursor = next_cursor
    except SortieError as exc:
        warnings.append(f"Sortie /api/v1/runs failed: {exc}")
    except Exception as exc:  # noqa: BLE001 - defensive guard
        warnings.append(f"Sortie /api/v1/runs unexpected error: {exc}")

    if truncated:
        warnings.append(f"Sortie /api/v1/runs reached --run-limit={target_limit}; older runs in window may be omitted")

    if state_ok and runs_ok and not truncated:
        status_code = "ok"
        available = True
    elif state_ok or runs_ok:
        status_code = "partial"
        available = True
    else:
        status_code = "error"
        available = False

    details: dict[str, Any] = {
        "runs_fetched": len(runs),
        "running_now": len((state or {}).get("running") or []) if state_ok else None,
    }
    if truncated:
        details["truncated"] = True
    clean_url = _sanitize_url(sortie_url)
    if clean_url:
        details["url"] = clean_url

    return SortieSnapshot(
        state=state,
        runs=runs,
        status=SourceStatus(
            name="sortie",
            status=status_code,
            available=available,
            warnings=warnings,
            details=details,
        ),
    )


def _split_repo(repo: str) -> tuple[str, str] | None:
    raw = (repo or "").strip()
    if "/" not in raw:
        return None
    owner, name = raw.split("/", 1)
    owner, name = owner.strip(), name.strip()
    if not owner or not name or "/" in name:
        return None
    return owner, name


def _pull_relevant_to_window(pr: dict[str, Any], window: TimeWindow) -> bool:
    """Whether a PR was created, updated, merged, or open during the window."""
    for key in ("merged_at", "updated_at", "created_at", "closed_at"):
        ts = parse_timestamp(pr.get(key))
        if ts is not None and window.start_ts <= ts <= window.end_ts:
            return True
    created = parse_timestamp(pr.get("created_at"))
    closed = parse_timestamp(pr.get("closed_at")) or parse_timestamp(pr.get("merged_at"))
    if pr.get("state") == "open":
        if created is None or created <= window.end_ts:
            return True
    elif created is not None and created <= window.end_ts and (closed is None or closed >= window.start_ts):
        return True
    return False


async def fetch_github(
    client: GitHubClient | None,
    repo: str,
    window: TimeWindow,
    *,
    has_token: bool = True,
    max_pr_check_lookups: int = _MAX_PR_CHECK_LOOKUPS,
) -> GitHubSnapshot:
    """Read GitHub PRs, commit check-runs, and Actions workflow runs via :class:`GitHubClient`."""
    if not (repo or "").strip():
        return GitHubSnapshot(
            status=SourceStatus(
                name="github",
                status="skipped",
                available=False,
                warnings=["GitHub repository not configured (pass --repo owner/repo)"],
            )
        )
    parts = _split_repo(repo)
    if parts is None:
        return GitHubSnapshot(
            status=SourceStatus(
                name="github",
                status="error",
                available=False,
                warnings=[f"invalid --repo value {repo!r}: expected owner/repo"],
            )
        )
    if client is None or not has_token:
        return GitHubSnapshot(
            status=SourceStatus(
                name="github",
                status="skipped",
                available=False,
                warnings=["GitHub token not configured (set WORKBENCH_GITHUB_TOKEN or pass --github-token)"],
                details={"repo": f"{parts[0]}/{parts[1]}"},
            )
        )

    owner, name = parts
    base = f"/repos/{quote(owner, safe='')}/{quote(name, safe='')}"
    warnings: list[str] = []
    pulls: list[dict[str, Any]] = []
    seen_pr_numbers: set[int] = set()
    check_runs_by_sha: dict[str, list[dict[str, Any]]] = {}
    workflow_runs: list[dict[str, Any]] = []
    pulls_ok = False

    try:
        for page_num in range(1, _MAX_GITHUB_PULL_PAGES + 1):
            params: dict[str, str] = {"state": "all", "sort": "updated", "direction": "desc", "per_page": "100"}
            if page_num > 1:
                params["page"] = str(page_num)
            raw_pulls = await client._call("GET", base + "/pulls", params=params)
            if not isinstance(raw_pulls, list):
                if not pulls_ok:
                    warnings.append("GitHub /pulls returned a non-list payload")
                break
            pulls_ok = True
            for pr in raw_pulls:
                if not isinstance(pr, dict):
                    continue
                num = pr.get("number")
                if isinstance(num, int) and not isinstance(num, bool):
                    if num in seen_pr_numbers:
                        continue
                    seen_pr_numbers.add(num)
                if _pull_relevant_to_window(pr, window):
                    pulls.append(pr)
            if len(raw_pulls) < 100:
                break
            last_updated = parse_timestamp(
                raw_pulls[-1].get("updated_at") if isinstance(raw_pulls[-1], dict) else None
            )
            if last_updated is not None and last_updated < window.start_ts:
                break
    except GitHubError as exc:
        warnings.append(f"GitHub /pulls failed: {exc}")
    except Exception as exc:  # noqa: BLE001 - defensive guard
        warnings.append(f"GitHub /pulls unexpected error: {exc}")

    check_lookups_capped = False
    if pulls_ok:
        # Prioritize open and merged PRs over closed-unmerged PRs when capping check-run lookups.
        ordered_pulls = sorted(
            pulls,
            key=lambda p: (0 if (p.get("merged_at") or p.get("state") == "open") else 1),
        )
        seen_shas: list[str] = []
        for pr in ordered_pulls:
            sha = ((pr.get("head") or {}).get("sha") if isinstance(pr.get("head"), dict) else None) or ""
            sha = sha.strip()
            if sha and sha not in seen_shas:
                seen_shas.append(sha)
            if len(seen_shas) >= max_pr_check_lookups:
                check_lookups_capped = len(ordered_pulls) > len(seen_shas)
                break

        sem = asyncio.Semaphore(8)

        async def _fetch_checks(sha: str) -> tuple[str, list[dict[str, Any]] | None, str | None]:
            async with sem:
                try:
                    body = await client._call(
                        "GET",
                        f"{base}/commits/{quote(sha, safe='')}/check-runs",
                        params={"per_page": "100"},
                    )
                    if isinstance(body, dict) and isinstance(body.get("check_runs"), list):
                        return sha, [c for c in body["check_runs"] if isinstance(c, dict)], None
                    return sha, None, None
                except GitHubError as exc:
                    return sha, None, str(exc)

        check_errors = 0
        for sha, checks, err in await asyncio.gather(*(_fetch_checks(s) for s in seen_shas)):
            if checks is not None:
                check_runs_by_sha[sha] = checks
            if err is not None:
                check_errors += 1
                if check_errors == 1:
                    warnings.append(f"GitHub check-runs lookup failed: {err}")

    # Optional workflow runs endpoint for workflow-level timings & reruns.
    wf_ok = False
    try:
        wf_body = await client._call("GET", base + "/actions/runs", params={"per_page": "100"})
        if isinstance(wf_body, dict) and isinstance(wf_body.get("workflow_runs"), list):
            workflow_runs = [w for w in wf_body["workflow_runs"] if isinstance(w, dict)]
            wf_ok = True
    except GitHubError as exc:
        # Workflow runs are supplementary when check-runs are available; warn only if pulls also failed.
        if not pulls_ok:
            warnings.append(f"GitHub /actions/runs failed: {exc}")

    if pulls_ok:
        status_code = "partial" if warnings else "ok"
        available = True
    elif wf_ok:
        status_code = "partial"
        available = True
    else:
        status_code = "error"
        available = False

    total_checks = sum(len(v) for v in check_runs_by_sha.values())
    details: dict[str, Any] = {
        "repo": f"{owner}/{name}",
        "pulls_in_window": len(pulls),
        "check_runs": total_checks,
        "workflow_runs": len(workflow_runs),
    }
    if check_lookups_capped:
        details["check_lookups_capped"] = True
    return GitHubSnapshot(
        pulls=pulls,
        check_runs_by_sha=check_runs_by_sha,
        workflow_runs=workflow_runs,
        status=SourceStatus(
            name="github",
            status=status_code,
            available=available,
            warnings=warnings,
            details=details,
        ),
    )


def _discover_repos_from_sortie(sortie: SortieSnapshot) -> list[str]:
    """Extract valid ``owner/repo`` repositories referenced by Sortie state or run history."""
    repos: list[str] = []
    seen: set[str] = set()

    def _add(candidate: Any) -> None:
        if not isinstance(candidate, str):
            return
        parts = _split_repo(candidate)
        if parts is None:
            return
        norm = f"{parts[0]}/{parts[1]}"
        if norm not in seen:
            seen.add(norm)
            repos.append(norm)

    if isinstance(sortie.state, dict):
        for p in sortie.state.get("pulls") or []:
            if isinstance(p, dict):
                _add(p.get("repository"))
        for key in ("running", "pending_reactions"):
            for entry in sortie.state.get(key) or []:
                if isinstance(entry, dict) and isinstance(entry.get("pull_request"), dict):
                    _add(entry["pull_request"].get("repository"))
    for run in sortie.runs:
        outcome = run.get("issue_outcome")
        if isinstance(outcome, dict) and isinstance(outcome.get("pull_request"), dict):
            _add(outcome["pull_request"].get("repository"))
        pr = run.get("pull_request")
        if isinstance(pr, dict):
            _add(pr.get("repository"))
    return repos


def _merge_github_snapshots(snapshots: Sequence[GitHubSnapshot]) -> GitHubSnapshot:
    """Merge per-repository :class:`GitHubSnapshot` results into a single snapshot."""
    if not snapshots:
        return GitHubSnapshot()
    if len(snapshots) == 1:
        return snapshots[0]

    pulls: list[dict[str, Any]] = []
    check_runs_by_sha: dict[str, list[dict[str, Any]]] = {}
    workflow_runs: list[dict[str, Any]] = []
    warnings: list[str] = []
    repos: list[str] = []
    statuses: list[str] = []
    any_avail = False

    for snap in snapshots:
        pulls.extend(snap.pulls)
        for sha, checks in snap.check_runs_by_sha.items():
            check_runs_by_sha.setdefault(sha, []).extend(checks)
        workflow_runs.extend(snap.workflow_runs)
        repo_name = snap.status.details.get("repo")
        if isinstance(repo_name, str) and repo_name:
            repos.append(repo_name)
        for w in snap.status.warnings:
            msg = f"{repo_name}: {w}" if repo_name else w
            warnings.append(msg)
        statuses.append(snap.status.status)
        if snap.status.available:
            any_avail = True

    if any_avail and all(s == "ok" for s in statuses):
        status_code = "ok"
    elif any_avail:
        status_code = "partial"
    else:
        status_code = "error"

    merged_details: dict[str, Any] = {
        "repos": repos,
        "pulls_in_window": len(pulls),
        "check_runs": sum(len(v) for v in check_runs_by_sha.values()),
        "workflow_runs": len(workflow_runs),
    }
    if any(snap.status.details.get("check_lookups_capped") for snap in snapshots):
        merged_details["check_lookups_capped"] = True

    return GitHubSnapshot(
        pulls=pulls,
        check_runs_by_sha=check_runs_by_sha,
        workflow_runs=workflow_runs,
        status=SourceStatus(
            name="github",
            status=status_code,
            available=any_avail,
            warnings=warnings,
            details=merged_details,
        ),
    )


def load_spec_store_snapshot(
    store_path: str | Path | None,
    *,
    root_key: str | None = None,
    approvals: Mapping[str, str] | None = None,
    key_types: tuple[str, ...] | None = None,
) -> SpecStoreSnapshot:
    """Load story approval states and dependency edges from a spec store via ``planlib``."""
    raw_path = str(store_path or "").strip()
    if not raw_path:
        return SpecStoreSnapshot(
            status=SourceStatus(
                name="spec_store",
                status="skipped",
                available=False,
                warnings=["Spec store path not configured (pass --store PATH or set WORKBENCH_STORE)"],
            )
        )

    root = Path(raw_path).expanduser()
    if not root.is_dir():
        return SpecStoreSnapshot(
            status=SourceStatus(
                name="spec_store",
                status="error",
                available=False,
                warnings=[f"Spec store directory does not exist: {root}"],
                details={"path": str(root)},
            )
        )

    warnings: list[str] = []
    try:
        schemas = Schemas.load(root)
        loaded = load_store(root, schemas)
    except (PlanLoadError, OSError, ValueError) as exc:
        return SpecStoreSnapshot(
            status=SourceStatus(
                name="spec_store",
                status="error",
                available=False,
                warnings=[f"Failed to load spec store {root}: {exc}"],
                details={"path": str(root)},
            )
        )

    if loaded.plan is None:
        err_msgs = [str(e) for e in loaded.errors[:3]]
        return SpecStoreSnapshot(
            status=SourceStatus(
                name="spec_store",
                status="error",
                available=False,
                warnings=[f"Spec store has no valid plan.yaml: {'; '.join(err_msgs) or 'missing plan'}"],
                details={"path": str(root)},
            )
        )

    for err in loaded.errors:
        warnings.append(f"spec store validation issue: {err}")

    signed = schemas.has("decision")
    derived_states = None
    if signed:
        keys = {
            f"{c}/{d['id']}"
            for c, bd in loaded.breakdowns.items()
            for d in (bd.doc.get("deliverables") or [])
            if isinstance(d, dict) and d.get("id")
        }
        rk = (root_key or "").strip() or None
        log = read_decisions(
            root,
            schemas,
            root_key=rk,
            stories=keys,
            **({"key_types": key_types} if key_types else {}),
        )
        if not log.checked and log.records:
            warnings.append(
                "spec store uses signed decisions without --plan-root-key / WORKBENCH_PLAN_ROOT_KEY; "
                "approved stories report as unapproved"
            )
        warnings.extend(log.warnings)
        for err in log.errors:
            warnings.append(f"spec store decision issue: {err}")
        derived_states = story_states(loaded, log, Facts())

    replaced_by = replacements(loaded)
    change_deps: dict[str, list[str]] = {
        entry["name"]: list(entry.get("depends_on") or [])
        for entry in (loaded.plan.get("changes") or [])
        if isinstance(entry, dict) and entry.get("name")
    }
    planned_changes = [
        entry["name"]
        for entry in (loaded.plan.get("changes") or [])
        if isinstance(entry, dict) and entry.get("name")
    ]

    stories: list[SpecStoreStory] = []
    approvals_map = approvals or {}

    for change in planned_changes:
        bd = loaded.breakdowns.get(change)
        if bd is None:
            continue
        bd_status = str(bd.doc.get("status") or "").strip().lower()
        for d in bd.doc.get("deliverables") or []:
            story_id = str(d["id"])
            plan_key = f"{change}/{story_id}"
            deps: list[str] = []
            for ref in d.get("depends_on") or []:
                resolved_dep = lineage_end(replaced_by, resolve_ref(change, ref), stop=plan_key)
                if resolved_dep != plan_key and resolved_dep not in deps:
                    deps.append(resolved_dep)

            if derived_states is not None and plan_key in derived_states:
                st = derived_states[plan_key].state
            else:
                if d.get("delivered_by"):
                    st = DELIVERED
                elif plan_key in approvals_map or d.get("approved") is True or bd_status == "approved":
                    st = APPROVED
                elif str(d.get("state") or "").strip().lower() in (APPROVED, DELIVERED, CANCELLED, RETIRED, "needs_revision"):
                    st = str(d.get("state")).strip().lower()
                else:
                    st = "draft"

            stories.append(
                SpecStoreStory(
                    plan_key=plan_key,
                    change=change,
                    story_id=story_id,
                    state=st,
                    dependencies=deps,
                    change_dependencies=list(change_deps.get(change, [])),
                )
            )

    return SpecStoreSnapshot(
        stories=stories,
        signed=signed,
        status=SourceStatus(
            name="spec_store",
            status="partial" if warnings else "ok",
            available=True,
            warnings=warnings,
            details={
                "path": str(root),
                "signed": signed,
                "changes": len(planned_changes),
                "total_stories": len(stories),
            },
        ),
    )


def _extract_hit_fields(hit: dict[str, Any]) -> dict[str, Any]:
    src = hit.get("_source")
    return src if isinstance(src, dict) else hit


def summarize_openobserve_payload(payload: Any) -> OpenObserveSummary:
    """Extract a concise summary of errors, warnings, and deferrals from an OpenObserve response."""
    hits: list[dict[str, Any]] = []
    reported_total: int | None = None
    if isinstance(payload, dict):
        if isinstance(payload.get("hits"), list):
            hits = [_extract_hit_fields(h) for h in payload["hits"] if isinstance(h, dict)]
        if isinstance(payload.get("total"), int) and not isinstance(payload.get("total"), bool):
            reported_total = payload["total"]
    elif isinstance(payload, list):
        hits = [_extract_hit_fields(h) for h in payload if isinstance(h, dict)]

    error_count = 0
    warn_count = 0
    deferral_count = 0
    deferrals_by_reason: dict[str, int] = {}
    error_messages: dict[str, int] = {}
    by_service: dict[str, int] = {}

    for rec in hits:
        svc = rec.get("service") or rec.get("service_name") or rec.get("component") or rec.get("logger")
        if isinstance(svc, str) and svc.strip():
            by_service[svc.strip()] = by_service.get(svc.strip(), 0) + 1

        level = str(rec.get("level") or rec.get("severity") or rec.get("severity_text") or "").strip().lower()
        status = str(rec.get("status") or "").strip().lower()
        err_val = rec.get("error") or rec.get("err")
        is_error = level in ("error", "err", "fatal", "critical") or status == "error" or (
            isinstance(err_val, str) and bool(err_val.strip())
        )
        is_warn = not is_error and level in ("warn", "warning")

        if is_error:
            error_count += 1
            msg = str(err_val or rec.get("message") or rec.get("msg") or "unknown error").strip()
            if len(msg) > 120:
                msg = msg[:117] + "..."
            error_messages[msg] = error_messages.get(msg, 0) + 1
        elif is_warn:
            warn_count += 1

        reason = rec.get("deferral_reason") or rec.get("yield_reason")
        if isinstance(reason, str) and reason.strip():
            deferral_count += 1
            rkey = reason.strip()
            deferrals_by_reason[rkey] = deferrals_by_reason.get(rkey, 0) + 1
        elif rec.get("pressure_gate_open") is False:
            deferral_count += 1
            deferrals_by_reason["pressure_gate"] = deferrals_by_reason.get("pressure_gate", 0) + 1

    top_errors = [
        {"message": msg, "count": count}
        for msg, count in sorted(error_messages.items(), key=lambda kv: (-kv[1], kv[0]))[:5]
    ]
    sorted_deferrals = dict(sorted(deferrals_by_reason.items(), key=lambda kv: (-kv[1], kv[0])))
    sorted_services = dict(sorted(by_service.items(), key=lambda kv: (-kv[1], kv[0])))
    total_hits = reported_total if reported_total is not None else len(hits)

    return OpenObserveSummary(
        total_hits=total_hits,
        error_count=error_count,
        warn_count=warn_count,
        deferral_count=deferral_count,
        deferrals_by_reason=sorted_deferrals,
        top_errors=top_errors,
        by_service=sorted_services,
    )


async def fetch_openobserve(
    url: str,
    window: TimeWindow,
    *,
    org: str = "default",
    stream: str = "default",
    user: str = "",
    password: str = "",
    token: str = "",
    client: httpx.AsyncClient | None = None,
    transport: httpx.AsyncBaseTransport | None = None,
    timeout: float = 15.0,
) -> OpenObserveSnapshot:
    """Query OpenObserve ``_search`` over ``window`` and summarize errors & deferrals."""
    raw_url = (url or "").strip()
    if not raw_url:
        return OpenObserveSnapshot(
            status=SourceStatus(
                name="openobserve",
                status="skipped",
                available=False,
                warnings=["OpenObserve URL not configured (pass --openobserve-url or set WORKBENCH_OPENOBSERVE_URL)"],
            )
        )

    base = raw_url.rstrip("/")
    display_url = _sanitize_url(raw_url)
    org_clean = (org or "default").strip() or "default"
    stream_clean = (stream or "default").strip() or "default"
    if base.endswith("/_search"):
        endpoint = base
    else:
        endpoint = f"{base}/api/{quote(org_clean, safe='')}/_search"

    safe_stream = stream_clean.replace('"', '""')
    payload = {
        "query": {
            "sql": f'SELECT * FROM "{safe_stream}" LIMIT 1000',
            "start_time": int(window.start_ts * 1_000_000),
            "end_time": int(window.end_ts * 1_000_000),
            "from": 0,
            "size": 1000,
        }
    }

    headers: dict[str, str] = {"Accept": "application/json"}
    auth: httpx.BasicAuth | None = None
    if token:
        headers["Authorization"] = f"Bearer {token}"
    elif user:
        auth = httpx.BasicAuth(user, password)

    owned = client is None
    http = client or httpx.AsyncClient(transport=transport, timeout=timeout)
    try:
        response = await http.post(endpoint, params={"type": "logs"}, json=payload, headers=headers, auth=auth)
        if response.status_code >= 400:
            detail = response.text.strip()[:200] or response.reason_phrase
            return OpenObserveSnapshot(
                status=SourceStatus(
                    name="openobserve",
                    status="error",
                    available=False,
                    warnings=[f"OpenObserve answered {response.status_code}: {detail}"],
                    details={"url": display_url, "org": org_clean, "stream": stream_clean},
                )
            )
        try:
            body = response.json()
        except ValueError as exc:
            return OpenObserveSnapshot(
                status=SourceStatus(
                    name="openobserve",
                    status="error",
                    available=False,
                    warnings=[f"OpenObserve returned invalid JSON: {exc}"],
                    details={"url": display_url, "org": org_clean, "stream": stream_clean},
                )
            )
    except httpx.HTTPError as exc:
        return OpenObserveSnapshot(
            status=SourceStatus(
                name="openobserve",
                status="error",
                available=False,
                warnings=[f"OpenObserve is unreachable: {exc}"],
                details={"url": display_url, "org": org_clean, "stream": stream_clean},
            )
        )
    finally:
        if owned:
            await http.aclose()

    summary = summarize_openobserve_payload(body)
    return OpenObserveSnapshot(
        summary=summary,
        status=SourceStatus(
            name="openobserve",
            status="ok",
            available=True,
            details={
                "url": display_url,
                "org": org_clean,
                "stream": stream_clean,
                "total_hits": summary.total_hits,
            },
        ),
    )


async def fetch_egress_usage(
    client: EgressClient | None,
    *,
    egress_url: str = "",
) -> EgressSnapshot:
    """Read live billing_mode summaries and subscription quota calibration from cp-egress ``GET /v1/usage``."""
    if client is None:
        return EgressSnapshot(
            status=SourceStatus(
                name="egress",
                status="skipped",
                available=False,
            )
        )

    display_url = _sanitize_url(egress_url)
    details: dict[str, Any] = {}
    if display_url:
        details["url"] = display_url

    try:
        payload = await client.usage()
    except EgressError as exc:
        return EgressSnapshot(
            status=SourceStatus(
                name="egress",
                status="error",
                available=False,
                warnings=[f"cp-egress /v1/usage failed: {exc}"],
                details=details,
            )
        )
    except Exception as exc:  # noqa: BLE001 - defensive guard
        return EgressSnapshot(
            status=SourceStatus(
                name="egress",
                status="error",
                available=False,
                warnings=[f"cp-egress /v1/usage unexpected error: {exc}"],
                details=details,
            )
        )

    quotas = extract_subscription_quotas(payload, source="cp-egress")
    billing_modes = extract_billing_modes(payload)
    details["subscription_quotas"] = len(quotas)
    details["billing_modes"] = len(billing_modes)
    return EgressSnapshot(
        usage=payload,
        subscription_quotas=quotas,
        billing_modes=billing_modes,
        status=SourceStatus(
            name="egress",
            status="ok",
            available=True,
            details=details,
        ),
    )


async def fetch_acp_gateway_status(
    client: ACPGatewayClient | None,
    *,
    acp_gateway_url: str = "",
) -> ACPGatewaySnapshot:
    """Read live subscription quota calibration and breaker state from acp-gateway ``GET /v1/acp/status``."""
    if client is None:
        return ACPGatewaySnapshot(
            status=SourceStatus(
                name="acp_gateway",
                status="skipped",
                available=False,
            )
        )

    display_url = _sanitize_url(acp_gateway_url)
    details: dict[str, Any] = {}
    if display_url:
        details["url"] = display_url

    try:
        payload = await client.status()
    except EgressError as exc:
        return ACPGatewaySnapshot(
            status=SourceStatus(
                name="acp_gateway",
                status="error",
                available=False,
                warnings=[f"acp-gateway /v1/acp/status failed: {exc}"],
                details=details,
            )
        )
    except Exception as exc:  # noqa: BLE001 - defensive guard
        return ACPGatewaySnapshot(
            status=SourceStatus(
                name="acp_gateway",
                status="error",
                available=False,
                warnings=[f"acp-gateway /v1/acp/status unexpected error: {exc}"],
                details=details,
            )
        )

    quotas = extract_subscription_quotas(payload, source="acp-gateway")
    billing_modes = extract_billing_modes(payload)
    breaker = payload.get("breaker") if isinstance(payload.get("breaker"), dict) else None
    details["subscription_quotas"] = len(quotas)
    if breaker and breaker.get("state"):
        details["breaker_state"] = str(breaker["state"])
    return ACPGatewaySnapshot(
        payload=payload,
        breaker=breaker,
        subscription_quotas=quotas,
        billing_modes=billing_modes,
        status=SourceStatus(
            name="acp_gateway",
            status="ok",
            available=True,
            details=details,
        ),
    )


# ---------------------------------------------------------------------------
# Metric computations (pure, deterministic functions over collected snapshots)
# ---------------------------------------------------------------------------


def _run_identity(run: dict[str, Any]) -> tuple[str, ...]:
    dispatch_id = str(run.get("dispatch_id") or "").strip()
    if dispatch_id:
        return ("dispatch", dispatch_id)
    run_id = run.get("run_id")
    if isinstance(run_id, int) and not isinstance(run_id, bool):
        return ("run_id", str(run_id))
    ident = str(run.get("issue_identifier") or "").strip()
    started = str(run.get("started_at") or "").strip()
    status = str(run.get("status") or "").strip()
    return ("fallback", ident, started, status)


def _is_ci_retry_run(run: dict[str, Any], prior_ci_failure_ts: float | None) -> bool:
    status = str(run.get("status") or "").strip().lower()
    if status == "ci_failed":
        # Sortie ci_failed rows record a CI verdict, not a CI-fix agent retry run.
        return False
    reaction = str(run.get("reaction_kind") or "").strip().lower()
    if reaction and any(tok in reaction for tok in _CI_RETRY_TOKENS):
        return True
    rule = str(run.get("rule_name") or "").strip().lower()
    if any(tok in rule for tok in ("ci-fix", "ci_fix", "fix-ci", "fix_ci", "ci-retry", "ci_retry")):
        return True
    reason = " ".join(str(run.get(k) or "") for k in ("trigger", "reason", "retry_reason", "error")).lower()
    if "ci" in reason and any(w in reason for w in ("retry", "fail", "fix", "check")):
        return True
    attempt = run.get("attempt")
    started = parse_timestamp(run.get("started_at"))
    return bool(
        isinstance(attempt, int)
        and not isinstance(attempt, bool)
        and attempt > 1
        and prior_ci_failure_ts is not None
        and started is not None
        and started >= prior_ci_failure_ts
    )


def _strip_branch_prefix(branch: str, branch_prefix: str) -> str:
    if branch_prefix and branch.lower().startswith(branch_prefix.lower()):
        return branch[len(branch_prefix):]
    return branch


def _match_pr_story(
    pr: dict[str, Any],
    known_stories: set[str],
    pr_to_story: dict[int, str],
    branch_prefix: str,
) -> str | None:
    """Resolve a GitHub PR to a Sortie story identifier if possible."""
    number = pr.get("number")
    if isinstance(number, int) and not isinstance(number, bool) and number in pr_to_story:
        return pr_to_story[number]

    head = pr.get("head") if isinstance(pr.get("head"), dict) else {}
    branch = str(head.get("ref") or "").strip()
    title = str(pr.get("title") or "").strip()

    norm_map = {_norm_key(s): s for s in known_stories if _norm_key(s)}

    if branch:
        stripped = _strip_branch_prefix(branch, branch_prefix)
        key = _norm_key(stripped)
        if key in norm_map:
            return norm_map[key]
        # Match when branch is "<change>--<story>" or ends with "--<story>"
        for nk, orig in sorted(norm_map.items()):
            if key == nk or key.endswith("--" + nk) or nk.endswith("--" + key):
                return orig

    if title:
        for orig in sorted(known_stories, key=lambda s: (-len(s), s)):
            if re.search(rf"(?<![a-z0-9]){re.escape(orig)}(?![a-z0-9])", title, re.IGNORECASE):
                return orig

    if branch:
        stripped = _strip_branch_prefix(branch, branch_prefix)
        return stripped or f"PR#{number}"
    return f"PR#{number}" if number is not None else None


def _compute_ci_metrics(
    github: GitHubSnapshot,
    window: TimeWindow,
) -> tuple[dict[str, list[tuple[float, float]]], dict[str, float], list[dict[str, Any]]]:
    """Compute per-SHA CI intervals, earliest failure timestamps, and per-job timing stats.

    Returns ``(intervals_by_sha, earliest_fail_by_sha, ci_jobs_ranked)``.
    """
    intervals_by_sha: dict[str, list[tuple[float, float]]] = {}
    earliest_fail_by_sha: dict[str, float] = {}
    job_durations: dict[str, list[float]] = {}
    job_failures: dict[str, int] = {}

    # 1. Commit check-runs (exact per-job timings)
    for sha, checks in github.check_runs_by_sha.items():
        for chk in checks:
            name = str(chk.get("name") or "unnamed-check").strip()
            start = parse_timestamp(chk.get("started_at"))
            end = parse_timestamp(chk.get("completed_at"))
            conclusion = str(chk.get("conclusion") or "").strip().lower()
            if conclusion == "skipped":
                continue
            if start is not None and end is not None and end >= start:
                if end <= window.start_ts or start >= window.end_ts:
                    continue
                dur = end - start
                intervals_by_sha.setdefault(sha, []).append((start, end))
                job_durations.setdefault(name, []).append(dur)
                if conclusion in ("failure", "timed_out", "action_required", "cancelled"):
                    job_failures[name] = job_failures.get(name, 0) + 1
                    prev = earliest_fail_by_sha.get(sha)
                    if prev is None or end < prev:
                        earliest_fail_by_sha[sha] = end
            elif conclusion in ("failure", "timed_out") and end is not None:
                job_failures[name] = job_failures.get(name, 0) + 1
                prev = earliest_fail_by_sha.get(sha)
                if prev is None or end < prev:
                    earliest_fail_by_sha[sha] = end

    # 2. Supplementary Actions workflow runs (only for SHAs lacking check-runs, or standalone workflows)
    for wf in github.workflow_runs:
        wf_status = str(wf.get("status") or "").strip().lower()
        if wf_status and wf_status != "completed" and not wf.get("completed_at"):
            continue
        sha = str(wf.get("head_sha") or "").strip()
        start = parse_timestamp(wf.get("run_started_at") or wf.get("created_at"))
        end = parse_timestamp(wf.get("updated_at") or wf.get("completed_at"))
        conclusion = str(wf.get("conclusion") or "").strip().lower()
        if conclusion == "skipped":
            continue
        if start is None or end is None or end < start:
            continue
        if end <= window.start_ts or start >= window.end_ts:
            continue
        if conclusion in ("failure", "timed_out") and sha:
            prev = earliest_fail_by_sha.get(sha)
            if prev is None or end < prev:
                earliest_fail_by_sha[sha] = end
        if sha and sha in github.check_runs_by_sha and github.check_runs_by_sha[sha]:
            # Check-runs already provide granular job timings for this SHA.
            continue
        name = str(wf.get("name") or "workflow").strip()
        dur = end - start
        if sha:
            intervals_by_sha.setdefault(sha, []).append((start, end))
        job_durations.setdefault(name, []).append(dur)
        if conclusion in ("failure", "timed_out", "cancelled"):
            job_failures[name] = job_failures.get(name, 0) + 1

    ci_jobs: list[dict[str, Any]] = []
    for name, durs in job_durations.items():
        med = percentile(durs, 50)
        p90 = percentile(durs, 90)
        mx = max(durs)
        fails = job_failures.get(name, 0)
        ci_jobs.append(
            {
                "name": name,
                "count": len(durs),
                "median_seconds": _round_opt(med, 2),
                "p90_seconds": _round_opt(p90, 2),
                "max_seconds": _round_opt(mx, 2),
                "failure_count": fails,
                "failure_ratio": round(fails / len(durs), 4) if durs else 0.0,
            }
        )
    ci_jobs.sort(key=lambda j: (-(j["median_seconds"] or 0.0), -(j["p90_seconds"] or 0.0), j["name"]))
    return intervals_by_sha, earliest_fail_by_sha, ci_jobs


def _compute_worker_utilization(
    sortie: SortieSnapshot,
    window: TimeWindow,
) -> dict[str, Any] | None:
    """Compute clipped active run-time vs available slot-time and live busy/free slots."""
    if not sortie.status.available:
        return None

    state = sortie.state or {}
    running_entries = [r for r in (state.get("running") or []) if isinstance(r, dict)]

    # Deduplicate finished runs and currently running entries.
    seen_ids: set[tuple[str, ...]] = set()
    active_run_seconds = 0.0
    for r in sortie.runs:
        ident = _run_identity(r)
        if ident in seen_ids:
            continue
        seen_ids.add(ident)
        if str(r.get("status") or "").strip().lower() == "ci_failed":
            continue
        start = parse_timestamp(r.get("started_at"))
        end = parse_timestamp(r.get("completed_at"))
        if start is None or end is None or end <= start:
            continue
        active_run_seconds += clip_interval(start, end, window.start_ts, window.end_ts)

    for r in running_entries:
        ident = _run_identity(r)
        if ident in seen_ids:
            continue
        seen_ids.add(ident)
        start = parse_timestamp(r.get("started_at") or r.get("dispatched_at"))
        if start is None:
            continue
        active_run_seconds += clip_interval(start, window.end_ts, window.start_ts, window.end_ts)

    # Determine slot capacity from Sortie config and/or remote worker declarations.
    cfg_agent = (state.get("config") or {}).get("agent") if isinstance(state.get("config"), dict) else {}
    raw_max_agents = cfg_agent.get("max_concurrent_agents") if isinstance(cfg_agent, dict) else None
    if raw_max_agents is None and isinstance(state.get("max_concurrent_agents"), int):
        raw_max_agents = state.get("max_concurrent_agents")
    configured_max_agents = (
        raw_max_agents
        if isinstance(raw_max_agents, int) and not isinstance(raw_max_agents, bool) and raw_max_agents > 0
        else None
    )

    remote_workers_info: list[dict[str, Any]] = []
    worker_slots_sum = 0
    has_remote_slots = False
    remote_block = state.get("workers")
    if isinstance(remote_block, dict) and isinstance(remote_block.get("workers"), list):
        running_by_worker: dict[str, int] = {}
        for r in running_entries:
            wname = str(r.get("worker") or "").strip()
            if wname:
                running_by_worker[wname] = running_by_worker.get(wname, 0) + 1
        for w in remote_block["workers"]:
            if not isinstance(w, dict):
                continue
            wid = str(w.get("id") or w.get("name") or "worker")
            gone = bool(w.get("gone"))
            decl = w.get("declaration") if isinstance(w.get("declaration"), dict) else {}
            slots = decl.get("run_slots")
            valid_slots = slots if isinstance(slots, int) and not isinstance(slots, bool) and slots > 0 else None
            busy = running_by_worker.get(wid, 0)
            if not gone and valid_slots is not None:
                worker_slots_sum += valid_slots
                has_remote_slots = True
            remote_workers_info.append(
                {
                    "id": wid,
                    "gone": gone,
                    "slots": valid_slots,
                    "busy": busy,
                    "free": max(0, valid_slots - busy) if valid_slots is not None and not gone else None,
                    "pressure": decl.get("pressure"),
                    "gate_open": decl.get("pressure_gate_open") is not False,
                }
            )

    worker_run_slots = worker_slots_sum if has_remote_slots else None
    if configured_max_agents is not None and worker_run_slots is not None:
        total_slots: int | None = min(configured_max_agents, worker_run_slots)
    elif configured_max_agents is not None:
        total_slots = configured_max_agents
    elif worker_run_slots is not None:
        total_slots = worker_run_slots
    else:
        total_slots = None

    current_busy_slots = len(running_entries) if sortie.state is not None else None
    current_free_slots = (
        max(0, total_slots - current_busy_slots)
        if total_slots is not None and current_busy_slots is not None
        else None
    )
    available_slot_seconds = (
        total_slots * window.duration_seconds
        if total_slots is not None and total_slots > 0 and window.duration_seconds > 0
        else None
    )
    utilization_pct = (
        round((active_run_seconds / available_slot_seconds) * 100.0, 2)
        if available_slot_seconds is not None and available_slot_seconds > 0
        else None
    )

    return {
        "available": True,
        "active_run_seconds": round(active_run_seconds, 2),
        "available_slot_seconds": _round_opt(available_slot_seconds, 2),
        "utilization_pct": utilization_pct,
        "total_slots": total_slots,
        "current_busy_slots": current_busy_slots,
        "current_free_slots": current_free_slots,
        "configured_max_agents": configured_max_agents,
        "worker_run_slots": worker_run_slots,
        "workers": remote_workers_info,
    }


def _compute_queue_depth(
    spec_store: SpecStoreSnapshot,
    sortie: SortieSnapshot,
    delivered_story_norms: set[str],
) -> dict[str, Any] | None:
    """Split backlog into ``approved_ready``, ``blocked`` (deps or holds/faults), and ``unapproved``."""
    if not spec_store.status.available and not sortie.status.available:
        return None

    state = sortie.state or {}
    open_faults = faults_of([("sortie", state, None)]) if sortie.state is not None else []

    fault_ids: set[str] = set()
    for f in open_faults:
        for s in f.get("stories") or []:
            ident = str(s.get("identifier") or "").strip()
            if ident:
                fault_ids.add(ident)

    budget_ids = {
        str(b.get("issue_identifier") or "").strip()
        for b in (state.get("budget_exhausted") or [])
        if isinstance(b, dict) and b.get("issue_identifier")
    }
    parked_ids = {
        str(p.get("issue_identifier") or "").strip()
        for p in (state.get("parked") or [])
        if isinstance(p, dict) and p.get("issue_identifier")
    }
    hold_ids = {
        str(h.get("issue_identifier") or "").strip()
        for h in (state.get("holds") or [])
        if isinstance(h, dict) and h.get("issue_identifier") and not h.get("expired")
    }
    active_ids = {
        str(r.get("issue_identifier") or "").strip()
        for key in ("running", "retrying")
        for r in (state.get(key) or [])
        if isinstance(r, dict) and r.get("issue_identifier")
    }

    fault_norms = {_norm_key(x) for x in fault_ids}
    budget_norms = {_norm_key(x) for x in budget_ids}
    parked_norms = {_norm_key(x) for x in parked_ids}
    hold_norms = {_norm_key(x) for x in hold_ids}
    active_norms = {_norm_key(x) for x in active_ids}

    if not spec_store.status.available:
        held_union = fault_ids | budget_ids | parked_ids | hold_ids
        return {
            "available": False,
            "approved_ready": None,
            "blocked": len(held_union),
            "unapproved": None,
            "in_progress": len(active_ids),
            "total_backlog": None,
            "blocked_breakdown": {
                "dependencies": None,
                "platform_faults": len(fault_ids),
                "budget_exhausted": len(budget_ids),
                "parked": len(parked_ids),
                "holds": len(hold_ids),
            },
        }

    # Build delivered lookup across spec store + merged PRs.
    by_key = {s.plan_key: s for s in spec_store.stories}
    delivered_keys = {
        s.plan_key
        for s in spec_store.stories
        if s.state in (DELIVERED, CANCELLED, RETIRED)
        or _norm_key(s.plan_key) in delivered_story_norms
        or _norm_key(s.story_id) in delivered_story_norms
    }
    stories_by_change: dict[str, list[SpecStoreStory]] = {}
    for s in spec_store.stories:
        stories_by_change.setdefault(s.change, []).append(s)

    def _matches(story: SpecStoreStory, norms: set[str]) -> bool:
        return _norm_key(story.plan_key) in norms or _norm_key(story.story_id) in norms

    def _has_unmet_dep(story: SpecStoreStory) -> bool:
        for dep in story.dependencies:
            if dep in by_key and dep not in delivered_keys:
                return True
        for dep_change in story.change_dependencies:
            dep_stories = stories_by_change.get(dep_change) or []
            if any(ds.plan_key not in delivered_keys for ds in dep_stories):
                return True
        return False

    approved_ready_keys: list[str] = []
    blocked_keys: list[str] = []
    unapproved_keys: list[str] = []
    in_progress_keys: list[str] = []

    dep_blocked = 0
    matched_fault = 0
    matched_budget = 0
    matched_parked = 0
    matched_hold = 0
    matched_sortie_norms: set[str] = set()

    for story in sorted(spec_store.stories, key=lambda s: s.plan_key):
        if story.plan_key in delivered_keys:
            continue
        if _matches(story, active_norms):
            in_progress_keys.append(story.plan_key)
            matched_sortie_norms.add(_norm_key(story.plan_key))
            matched_sortie_norms.add(_norm_key(story.story_id))
            continue

        is_fault = _matches(story, fault_norms)
        is_budget = _matches(story, budget_norms)
        is_parked = _matches(story, parked_norms)
        is_hold = _matches(story, hold_norms)
        if is_fault or is_budget or is_parked or is_hold:
            matched_sortie_norms.add(_norm_key(story.plan_key))
            matched_sortie_norms.add(_norm_key(story.story_id))

        if story.state == APPROVED:
            is_dep = _has_unmet_dep(story)
            if is_dep:
                dep_blocked += 1
            if is_fault:
                matched_fault += 1
            if is_budget:
                matched_budget += 1
            if is_parked:
                matched_parked += 1
            if is_hold:
                matched_hold += 1

            if is_dep or is_fault or is_budget or is_parked or is_hold:
                blocked_keys.append(story.plan_key)
            else:
                approved_ready_keys.append(story.plan_key)
        else:
            unapproved_keys.append(story.plan_key)

    # Also include any Sortie-held stories whose identifier wasn't matched to a spec-store key.
    extra_fault = [x for x in sorted(fault_ids) if _norm_key(x) not in matched_sortie_norms]
    extra_budget = [x for x in sorted(budget_ids) if _norm_key(x) not in matched_sortie_norms]
    extra_parked = [x for x in sorted(parked_ids) if _norm_key(x) not in matched_sortie_norms]
    extra_hold = [x for x in sorted(hold_ids) if _norm_key(x) not in matched_sortie_norms]
    extra_held_union = sorted(set(extra_fault) | set(extra_budget) | set(extra_parked) | set(extra_hold))
    blocked_keys.extend(extra_held_union)

    extra_active = [x for x in sorted(active_ids) if _norm_key(x) not in matched_sortie_norms]
    in_progress_count = len(in_progress_keys) + len(extra_active)

    approved_ready_count = len(approved_ready_keys)
    blocked_count = len(blocked_keys)
    unapproved_count = len(unapproved_keys)

    return {
        "available": True,
        "approved_ready": approved_ready_count,
        "blocked": blocked_count,
        "unapproved": unapproved_count,
        "in_progress": in_progress_count,
        "total_backlog": approved_ready_count + blocked_count + unapproved_count,
        "blocked_breakdown": {
            "dependencies": dep_blocked,
            "platform_faults": matched_fault + len(extra_fault),
            "budget_exhausted": matched_budget + len(extra_budget),
            "parked": matched_parked + len(extra_parked),
            "holds": matched_hold + len(extra_hold),
        },
    }


def _rank_choke_points(
    *,
    sortie: SortieSnapshot,
    cycle_time: dict[str, Any],
    story_cycles: list[tuple[str, float]],
    phase_split: dict[str, Any],
    retry_rework: dict[str, Any],
    worker_utilization: dict[str, Any] | None,
    queue_depth: dict[str, Any] | None,
    ci_jobs: list[dict[str, Any]],
    openobserve: OpenObserveSummary | None,
    top: int,
) -> list[ChokePoint]:
    """Identify and deterministically rank the top factory bottlenecks."""
    candidates: list[tuple[float, str, str, str, str, str, dict[str, Any]]] = []
    # tuple: (score, category, subject, severity, summary, metric, details)

    # 1. Open platform faults
    if sortie.state is not None:
        for fault in faults_of([("sortie", sortie.state, None)]):
            held = len(fault.get("stories") or [])
            needs_person = bool(fault.get("action"))
            score = 100.0 + 15.0 * max(1, held) + (20.0 if needs_person else 0.0)
            severity = "critical" if needs_person or held >= 2 else "high"
            cause = fault.get("cause") or "unspecified cause"
            fclass = fault.get("class") or "platform_fault"
            summary = f"Open platform fault ({fclass}) holding {held} story(ies): {cause}"
            metric = f"holds {held} story(ies)" + (" (action required)" if needs_person else "")
            candidates.append(
                (
                    score,
                    "platform_fault",
                    fault["id"],
                    severity,
                    summary,
                    metric,
                    {"class": fclass, "held_stories": held, "action": fault.get("action")},
                )
            )

    # 2. Queue starvation
    if queue_depth is not None and queue_depth.get("approved_ready") is not None:
        ready = int(queue_depth["approved_ready"])
        blocked = int(queue_depth.get("blocked") or 0)
        unapproved = int(queue_depth.get("unapproved") or 0)
        free_slots = (worker_utilization or {}).get("current_free_slots")
        util_pct = (worker_utilization or {}).get("utilization_pct")
        idle_workers = (free_slots is not None and free_slots > 0) or (util_pct is not None and util_pct < 50.0)
        if ready == 0 and (idle_workers or blocked > 0 or unapproved > 0):
            causes: list[str] = []
            bd = queue_depth.get("blocked_breakdown") or {}
            if unapproved > 0:
                causes.append(f"{unapproved} unapproved")
            if (bd.get("dependencies") or 0) > 0:
                causes.append(f"{bd['dependencies']} dependency-blocked")
            if (bd.get("platform_faults") or 0) > 0:
                causes.append(f"{bd['platform_faults']} fault-held")
            if (bd.get("budget_exhausted") or 0) > 0:
                causes.append(f"{bd['budget_exhausted']} budget-exhausted")
            if (bd.get("parked") or 0) > 0:
                causes.append(f"{bd['parked']} parked")
            if (bd.get("holds") or 0) > 0:
                causes.append(f"{bd['holds']} held")
            cause_text = ", ".join(causes) if causes else "backlog empty"
            score = (88.0 if idle_workers else 65.0) + min(25.0, (blocked + unapproved) * 2.0)
            severity = "high" if idle_workers else "medium"
            slot_note = f", {free_slots} free worker slot(s)" if free_slots is not None else ""
            candidates.append(
                (
                    score,
                    "queue_starvation",
                    "queue",
                    severity,
                    f"Queue starvation: 0 approved_ready stories ({cause_text}){slot_note}",
                    f"0 ready / {blocked} blocked / {unapproved} unapproved",
                    {"approved_ready": ready, "blocked": blocked, "unapproved": unapproved, "free_slots": free_slots},
                )
            )

    # 3. Largest phase sink
    phase_entries = [
        (phase_name, phase_split[phase_name])
        for phase_name in ("build", "ci", "review")
        if phase_split[phase_name].get("median_seconds") is not None
        and (phase_split[phase_name].get("median_seconds") or 0.0) > 0
    ]
    if phase_entries:
        phase_entries.sort(key=lambda item: (-(item[1]["median_seconds"] or 0.0), item[0]))
        dom_name, dom = phase_entries[0]
        share = float(dom.get("share_pct") or 0.0)
        med = float(dom["median_seconds"])
        if len(phase_entries) >= 2 or med >= 60.0:
            score = share + min(25.0, med / 120.0)
            severity = "high" if share >= 50.0 else ("medium" if share >= 35.0 else "low")
            candidates.append(
                (
                    score,
                    "phase_sink",
                    f"phase:{dom_name}",
                    severity,
                    f"Largest phase sink: {dom_name} takes {share:.1f}% of median cycle time ({format_duration(med)})",
                    f"{share:.1f}% share (median {format_duration(med)})",
                    {"phase": dom_name, "median_seconds": med, "share_pct": share},
                )
            )

    # 4. Slowest CI jobs (top 3 candidates)
    for job in ci_jobs[:3]:
        med = float(job.get("median_seconds") or 0.0)
        p90 = job.get("p90_seconds")
        fail_ratio = float(job.get("failure_ratio") or 0.0)
        if med <= 0 and job.get("failure_count", 0) == 0:
            continue
        score = min(92.0, 20.0 + (med / 20.0) + fail_ratio * 25.0)
        severity = "high" if med >= 600.0 or fail_ratio >= 0.3 else ("medium" if med >= 180.0 else "low")
        candidates.append(
            (
                score,
                "slow_ci_job",
                job["name"],
                severity,
                (
                    f"Slow CI job '{job['name']}': median {format_duration(med)}, p90 {format_duration(p90)} "
                    f"({job['count']} run(s), {job['failure_count']} failed)"
                ),
                f"median {format_duration(med)} / p90 {format_duration(p90)}",
                dict(job),
            )
        )

    # 5. Most-retried stories (top 3 candidates with >= 2 runs)
    for item in (retry_rework.get("most_retried_stories") or [])[:3]:
        total = int(item["total_runs"])
        failed = int(item["failed_runs"])
        stopped = int(item["stopped_runs"])
        ci_retries = int(item["ci_retry_runs"])
        if total < 2:
            continue
        score = min(90.0, 25.0 + (total - 1) * 15.0 + failed * 10.0 + stopped * 6.0 + ci_retries * 8.0)
        severity = "high" if total >= 4 or failed >= 2 else "medium"
        candidates.append(
            (
                score,
                "retried_story",
                item["story"],
                severity,
                f"Retried story {item['story']}: {total} runs ({failed} failed, {stopped} stopped, {ci_retries} CI retries)",
                f"{total} runs ({failed} failed, {ci_retries} CI retries)",
                dict(item),
            )
        )

    # 6. Slowest story outlier
    if story_cycles:
        slowest_id, slowest_sec = min(story_cycles, key=lambda x: (-x[1], x[0]))
        med_cycle = cycle_time.get("median_seconds") or 0.0
        if slowest_sec > 0 and (len(story_cycles) == 1 or slowest_sec >= max(300.0, med_cycle * 1.5)):
            score = min(80.0, 15.0 + (slowest_sec / 180.0))
            severity = "medium" if slowest_sec >= 3600.0 or (med_cycle > 0 and slowest_sec >= med_cycle * 2.0) else "low"
            candidates.append(
                (
                    score,
                    "slow_story",
                    slowest_id,
                    severity,
                    f"Slowest story {slowest_id}: cycle time {format_duration(slowest_sec)}",
                    f"cycle {format_duration(slowest_sec)}",
                    {"story": slowest_id, "cycle_seconds": round(slowest_sec, 2)},
                )
            )

    # 7. OpenObserve errors / deferrals
    if openobserve is not None and (openobserve.error_count > 0 or openobserve.deferral_count > 0):
        score = min(85.0, 20.0 + openobserve.error_count * 2.0 + openobserve.deferral_count * 3.0)
        severity = "high" if openobserve.error_count >= 10 or openobserve.deferral_count >= 10 else "medium"
        candidates.append(
            (
                score,
                "openobserve_errors",
                "openobserve",
                severity,
                f"OpenObserve telemetry: {openobserve.error_count} error(s), {openobserve.deferral_count} deferral(s)",
                f"{openobserve.error_count} errors / {openobserve.deferral_count} deferrals",
                {"error_count": openobserve.error_count, "deferral_count": openobserve.deferral_count},
            )
        )

    candidates.sort(key=lambda c: (-c[0], c[1], c[2]))
    limit = max(1, top)
    return [
        ChokePoint(
            rank=idx + 1,
            category=cat,
            severity=sev,
            score=score,
            subject=subj,
            summary=summary,
            metric=metric,
            details=details,
        )
        for idx, (score, cat, subj, sev, summary, metric, details) in enumerate(candidates[:limit])
    ]


# ---------------------------------------------------------------------------
# Scorecard assembly & rendering
# ---------------------------------------------------------------------------


@dataclass
class Scorecard:
    """Computed factory throughput and bottleneck scorecard."""

    window: TimeWindow
    generated_at: datetime
    sources: dict[str, SourceStatus]
    warnings: list[str]
    cycle_time: dict[str, Any]
    phase_split: dict[str, Any]
    retry_rework: dict[str, Any]
    worker_utilization: dict[str, Any] | None
    queue_depth: dict[str, Any] | None
    ci_jobs: list[dict[str, Any]]
    openobserve: OpenObserveSummary | None
    choke_points: list[ChokePoint]
    subscription_quotas: list[dict[str, Any]] | None = None
    billing_modes: dict[str, dict[str, Any]] | None = None
    acp_breaker: dict[str, Any] | None = None

    def as_dict(self) -> dict[str, Any]:
        doc: dict[str, Any] = {
            "schema_version": SCHEMA_VERSION,
            "generated_at": format_iso(self.generated_at),
            "window": self.window.as_dict(),
            "sources": {name: status.as_dict() for name, status in self.sources.items()},
            "warnings": list(self.warnings),
            "cycle_time": dict(self.cycle_time),
            "phase_split": dict(self.phase_split),
            "retry_rework": dict(self.retry_rework),
            "worker_utilization": dict(self.worker_utilization) if self.worker_utilization is not None else None,
            "queue_depth": dict(self.queue_depth) if self.queue_depth is not None else None,
            "ci_jobs": [dict(j) for j in self.ci_jobs],
            "openobserve": self.openobserve.as_dict() if self.openobserve is not None else None,
            "choke_points": [cp.as_dict() for cp in self.choke_points],
        }
        if self.subscription_quotas is not None or self.billing_modes is not None:
            doc["subscription_quotas"] = [dict(q) for q in (self.subscription_quotas or [])]
            doc["billing_modes"] = {k: dict(v) for k, v in (self.billing_modes or {}).items()}
        if self.acp_breaker is not None:
            doc["acp_breaker"] = dict(self.acp_breaker)
        return doc

    def render_terminal(self) -> str:
        """Render a concise, deterministic, human-readable scorecard table."""
        lines: list[str] = [
            (
                f"Factory Throughput Scorecard (window: {self.window.since_spec} | "
                f"{self.window.start_iso} .. {self.window.end_iso})"
            ),
            "=" * 78,
        ]

        # Sources
        lines.append("")
        lines.append("Sources")
        lines.extend(
            _format_table(
                ["Source", "Status", "Details"],
                [
                    [name, st.status, _source_detail_text(st)]
                    for name, st in self.sources.items()
                ],
            )
        )
        if self.warnings:
            lines.append("")
            lines.append("Warnings:")
            for w in self.warnings:
                lines.append(f"  ! {w}")

        # 1. Story Cycle Time
        ct = self.cycle_time
        lines.append("")
        lines.append("1. Story Cycle Time")
        lines.extend(
            _format_table(
                ["Completed", "Median", "P90", "Min", "Max"],
                [
                    [
                        str(ct["count"]),
                        format_duration(ct["median_seconds"]),
                        format_duration(ct["p90_seconds"]),
                        format_duration(ct["min_seconds"]),
                        format_duration(ct["max_seconds"]),
                    ]
                ],
                right_align={0, 1, 2, 3, 4},
            )
        )

        # 2. Phase Duration Split
        ps = self.phase_split
        lines.append("")
        lines.append("2. Phase Duration Split (Build vs. CI vs. Review)")
        phase_rows: list[list[str]] = []
        for phase_name in ("build", "ci", "review"):
            p = ps[phase_name]
            share = f"{p['share_pct']:.1f}%" if p["share_pct"] is not None else "n/a"
            phase_rows.append(
                [
                    phase_name,
                    str(p["sample_count"]),
                    format_duration(p["median_seconds"]),
                    format_duration(p["p90_seconds"]),
                    share,
                ]
            )
        lines.extend(_format_table(["Phase", "Samples", "Median", "P90", "Share"], phase_rows, right_align={1, 2, 3, 4}))

        # 3. Retry / Rework Rate
        rr = self.retry_rework
        lines.append("")
        lines.append("3. Retry & Rework Rate")
        rpc = f"{rr['runs_per_completed_story']:.2f}" if rr["runs_per_completed_story"] is not None else "n/a"
        lines.extend(
            _format_table(
                ["Metric", "Value", "Ratio"],
                [
                    ["Total finished runs", str(rr["total_runs"]), "-"],
                    ["Runs / completed story", rpc, "-"],
                    ["Failed runs", str(rr["failed_runs"]), _fmt_pct(rr["failed_ratio"])],
                    ["Stopped runs", str(rr["stopped_runs"]), _fmt_pct(rr["stopped_ratio"])],
                    ["CI-retry runs", str(rr["ci_retry_runs"]), _fmt_pct(rr["ci_retry_ratio"])],
                    ["Currently retrying", str(rr["retrying_now"]), "-"],
                ],
                right_align={1, 2},
            )
        )

        # 4. Worker Slot Utilization
        lines.append("")
        lines.append("4. Worker Slot Utilization")
        wu = self.worker_utilization
        if wu is None:
            lines.append("  unavailable (Sortie source not available)")
        else:
            util = f"{wu['utilization_pct']:.1f}%" if wu["utilization_pct"] is not None else "n/a"
            busy = str(wu["current_busy_slots"]) if wu["current_busy_slots"] is not None else "n/a"
            total_s = str(wu["total_slots"]) if wu["total_slots"] is not None else "n/a"
            free_s = str(wu["current_free_slots"]) if wu["current_free_slots"] is not None else "n/a"
            lines.extend(
                _format_table(
                    ["Active Run-Time", "Available Slot-Time", "Utilization", "Busy / Slots", "Free"],
                    [
                        [
                            format_duration(wu["active_run_seconds"]),
                            format_duration(wu["available_slot_seconds"]),
                            util,
                            f"{busy} / {total_s}",
                            free_s,
                        ]
                    ],
                    right_align={0, 1, 2, 3, 4},
                )
            )

        # 5. Queue Depth
        lines.append("")
        lines.append("5. Queue Depth")
        qd = self.queue_depth
        if qd is None:
            lines.append("  unavailable (spec store and Sortie sources not available)")
        else:
            bd = qd["blocked_breakdown"]
            dep_str = str(bd["dependencies"]) if bd["dependencies"] is not None else "n/a"
            blocked_detail = (
                f"deps={dep_str}, faults={bd['platform_faults']}, budget={bd['budget_exhausted']}, "
                f"parked={bd['parked']}, holds={bd['holds']}"
            )
            lines.extend(
                _format_table(
                    ["Bucket", "Count", "Details"],
                    [
                        ["approved_ready", _fmt_int(qd["approved_ready"]), "ready for dispatch"],
                        ["blocked", _fmt_int(qd["blocked"]), blocked_detail],
                        ["unapproved", _fmt_int(qd["unapproved"]), "draft / needs_revision"],
                        ["in_progress", _fmt_int(qd["in_progress"]), "running / retrying now"],
                    ],
                    right_align={1},
                )
            )

        # Slowest CI Jobs (when GitHub CI data is available)
        if self.ci_jobs:
            lines.append("")
            lines.append("Slowest CI Jobs")
            lines.extend(
                _format_table(
                    ["Job", "Runs", "Median", "P90", "Failed"],
                    [
                        [
                            j["name"],
                            str(j["count"]),
                            format_duration(j["median_seconds"]),
                            format_duration(j["p90_seconds"]),
                            f"{j['failure_count']} ({j['failure_ratio'] * 100:.0f}%)",
                        ]
                        for j in self.ci_jobs[:5]
                    ],
                    right_align={1, 2, 3, 4},
                )
            )

        # OpenObserve Summary (when available)
        if self.openobserve is not None:
            oo = self.openobserve
            lines.append("")
            lines.append("OpenObserve Summary")
            lines.extend(
                _format_table(
                    ["Hits", "Errors", "Warnings", "Deferrals"],
                    [[str(oo.total_hits), str(oo.error_count), str(oo.warn_count), str(oo.deferral_count)]],
                    right_align={0, 1, 2, 3},
                )
            )

        # Subscription Quotas & Billing Modes (when egress, acp-gateway, or run billing telemetry is present)
        if self.subscription_quotas:
            lines.append("")
            lines.append("Subscription Quotas")
            q_rows: list[list[str]] = []
            for q in self.subscription_quotas:
                cap = q.get("estimated_window_capacity_tokens")
                pct = q.get("estimated_quota_used_pct")
                samples = q.get("calibration_samples", 0)
                win_tokens = q.get("window_tokens_used", q.get("tokens_consumed_in_window", 0))
                q_rows.append(
                    [
                        f"{q['provider']}/{q['account']}/{q['model']}",
                        format_tokens(win_tokens),
                        format_tokens(cap) if cap is not None else "n/a",
                        format_quota_status(pct, samples),
                        str(q.get("confidence", "uncalibrated")),
                        str(samples),
                    ]
                )
            lines.extend(
                _format_table(
                    ["Bucket", "Window Tokens", "Est. Capacity", "Quota Status", "Confidence", "Samples"],
                    q_rows,
                    right_align={1, 2, 5},
                )
            )

        if self.billing_modes:
            lines.append("")
            lines.append("Billing Modes")
            sub_pct, sub_samples = aggregate_subscription_quota_pct(self.subscription_quotas)
            bm_rows: list[list[str]] = []
            for mode, bm in sorted(self.billing_modes.items()):
                tokens = bm.get("total_tokens", 0)
                usage_str = format_billing_usage(
                    mode,
                    cost_usd=bm.get("cost_usd"),
                    total_tokens=tokens,
                    estimated_quota_used_pct=sub_pct if mode == "subscription" else None,
                    calibration_samples=sub_samples if mode == "subscription" else 0,
                )
                bm_rows.append(
                    [
                        mode,
                        format_tokens(tokens),
                        str(bm.get("requests", 0)),
                        usage_str,
                    ]
                )
            lines.extend(
                _format_table(
                    ["Billing Mode", "Total Tokens", "Requests", "Usage / Spend"],
                    bm_rows,
                    right_align={1, 2, 3},
                )
            )

        # 6. Ranked Top Choke Points
        lines.append("")
        lines.append("6. Ranked Top Choke Points")
        if not self.choke_points:
            lines.append("  none detected in this window")
        else:
            lines.extend(
                _format_table(
                    ["#", "Severity", "Category", "Subject", "Metric", "Summary"],
                    [
                        [
                            str(cp.rank),
                            cp.severity,
                            cp.category,
                            cp.subject,
                            cp.metric,
                            cp.summary,
                        ]
                        for cp in self.choke_points
                    ],
                    right_align={0},
                )
            )

        return "\n".join(lines)


def _fmt_pct(ratio: float | None) -> str:
    if ratio is None:
        return "n/a"
    return f"{ratio * 100.0:.1f}%"


def _fmt_int(val: int | None) -> str:
    return str(val) if val is not None else "n/a"


def _source_detail_text(st: SourceStatus) -> str:
    if not st.details:
        return st.warnings[0] if st.warnings else st.status
    parts = [f"{k}={v}" for k, v in st.details.items() if v is not None]
    return ", ".join(parts) if parts else st.status


def _format_table(headers: list[str], rows: list[list[str]], *, right_align: set[int] | None = None) -> list[str]:
    right = right_align or set()
    clean_headers = [" ".join(str(h).splitlines()).strip() for h in headers]
    clean_rows = [[" ".join(str(cell).splitlines()).strip() for cell in row] for row in rows]
    widths = [len(h) for h in clean_headers]
    for row in clean_rows:
        for i, cell in enumerate(row):
            widths[i] = max(widths[i], len(cell))

    def fmt_row(cells: list[str]) -> str:
        formatted = [
            cell.rjust(widths[i]) if i in right else cell.ljust(widths[i])
            for i, cell in enumerate(cells)
        ]
        return "  " + "  ".join(formatted).rstrip()

    out = [fmt_row(clean_headers), "  " + "  ".join("-" * w for w in widths)]
    for row in clean_rows:
        out.append(fmt_row(row))
    return out


def _billing_modes_from_runs(runs: Sequence[Mapping[str, Any]]) -> dict[str, dict[str, Any]]:
    """Aggregate billing_mode totals from Sortie runs that carry billing telemetry."""
    out: dict[str, dict[str, Any]] = {}
    for run in runs:
        if not isinstance(run, Mapping):
            continue
        raw_mode = run.get("billing_mode")
        raw_cost = _as_opt_float(run.get("cost_usd"))
        raw_tokens = run.get("total_tokens")
        if raw_mode is None and raw_cost is None and raw_tokens is None:
            continue
        mode = normalize_billing_mode(raw_mode, default="api")
        entry = out.setdefault(
            mode,
            {
                "billing_mode": mode,
                "input_tokens": 0,
                "output_tokens": 0,
                "cache_read_tokens": 0,
                "cache_write_tokens": 0,
                "total_tokens": 0,
                "requests": 0,
                "job_count": 0,
                "cost_usd": None,
            },
        )
        in_tok = max(0, _as_int(run.get("input_tokens")))
        out_tok = max(0, _as_int(run.get("output_tokens")))
        cr_tok = max(0, _as_int(run.get("cache_read_tokens")))
        cw_tok = max(0, _as_int(run.get("cache_write_tokens")))
        total_tok = max(0, _as_int(raw_tokens, in_tok + out_tok + cr_tok + cw_tok))
        entry["input_tokens"] += in_tok
        entry["output_tokens"] += out_tok
        entry["cache_read_tokens"] += cr_tok
        entry["cache_write_tokens"] += cw_tok
        entry["total_tokens"] += total_tok
        entry["requests"] += max(0, _as_int(run.get("requests"), 1))
        entry["job_count"] += 1
        if mode == "api" and raw_cost is not None:
            entry["cost_usd"] = round((entry["cost_usd"] or 0.0) + raw_cost, 6)
    return dict(sorted(out.items()))


def compute_scorecard(
    window: TimeWindow,
    *,
    sortie: SortieSnapshot | None = None,
    github: GitHubSnapshot | None = None,
    spec_store: SpecStoreSnapshot | None = None,
    openobserve: OpenObserveSnapshot | None = None,
    egress: EgressSnapshot | None = None,
    acp_gateway: ACPGatewaySnapshot | None = None,
    branch_prefix: str = "sortie/",
    top: int = 5,
    generated_at: datetime | None = None,
) -> Scorecard:
    """Pure, deterministic scorecard calculation over pre-collected source snapshots."""
    sortie_snap = sortie or SortieSnapshot()
    github_snap = github or GitHubSnapshot()
    store_snap = spec_store or SpecStoreSnapshot()
    oo_snap = openobserve or OpenObserveSnapshot()

    sources = {
        "sortie": sortie_snap.status,
        "github": github_snap.status,
        "spec_store": store_snap.status,
        "openobserve": oo_snap.status,
    }
    if egress is not None:
        sources["egress"] = egress.status
    if acp_gateway is not None:
        sources["acp_gateway"] = acp_gateway.status
    warnings: list[str] = []
    for name, st in sources.items():
        for w in st.warnings:
            warnings.append(f"{name}: {w}")

    # Filter Sortie finished runs to those overlapping the window, deduplicated.
    seen_runs: set[tuple[str, ...]] = set()
    window_runs: list[dict[str, Any]] = []
    all_runs_by_story: dict[str, list[dict[str, Any]]] = {}
    for r in sortie_snap.runs:
        ident = _run_identity(r)
        if ident in seen_runs:
            continue
        seen_runs.add(ident)
        story = str(r.get("issue_identifier") or "").strip()
        if story:
            all_runs_by_story.setdefault(story, []).append(r)
        start = parse_timestamp(r.get("started_at"))
        end = parse_timestamp(r.get("completed_at"))
        if start is None and end is None:
            continue
        if start is not None and end is not None:
            if end <= window.start_ts or start >= window.end_ts:
                continue
        elif start is not None:
            if start < window.start_ts or start >= window.end_ts:
                continue
        elif end is not None and (end <= window.start_ts or end > window.end_ts):
            continue
        window_runs.append(r)

    # Map PR numbers to Sortie stories from Sortie state and run history.
    pr_to_story: dict[int, str] = {}

    def _record_pr_mapping(pr_obj: Any, story_name: Any) -> None:
        story_str = str(story_name or "").strip()
        if not story_str:
            return
        if isinstance(pr_obj, dict):
            num = pr_obj.get("number")
            if isinstance(num, int) and not isinstance(num, bool):
                pr_to_story.setdefault(num, story_str)
        elif isinstance(pr_obj, int) and not isinstance(pr_obj, bool):
            pr_to_story.setdefault(pr_obj, story_str)

    if sortie_snap.state is not None:
        for p in sortie_snap.state.get("pulls") or []:
            if isinstance(p, dict):
                _record_pr_mapping(p, p.get("issue_identifier"))
        for key in ("running", "pending_reactions"):
            for entry in sortie_snap.state.get(key) or []:
                if isinstance(entry, dict):
                    _record_pr_mapping(entry.get("pull_request"), entry.get("issue_identifier"))
    for r in sortie_snap.runs:
        story_id = r.get("issue_identifier")
        outcome = r.get("issue_outcome")
        if isinstance(outcome, dict):
            _record_pr_mapping(outcome.get("pull_request"), story_id)
        _record_pr_mapping(r.get("pr_number"), story_id)
        _record_pr_mapping(r.get("pull_request"), story_id)

    known_stories = set(all_runs_by_story.keys())
    if sortie_snap.state is not None:
        for key in ("running", "retrying", "pending_reactions", "between_stages", "parked", "budget_exhausted"):
            for r in sortie_snap.state.get(key) or []:
                if isinstance(r, dict) and r.get("issue_identifier"):
                    known_stories.add(str(r["issue_identifier"]).strip())
    for s in store_snap.stories:
        known_stories.add(s.plan_key)
        known_stories.add(s.story_id)

    # CI metrics from GitHub
    ci_intervals_by_sha, earliest_fail_by_sha, ci_jobs = _compute_ci_metrics(github_snap, window)

    # Correlate GitHub PRs to stories and gather per-story CI / review timings.
    story_ci_seconds: dict[str, float] = {}
    story_ci_end: dict[str, float] = {}
    story_ci_fail_ts: dict[str, float] = {}
    merged_prs_by_story: dict[str, dict[str, Any]] = {}
    open_pr_stories: set[str] = set()
    delivered_story_norms: set[str] = set()

    for pr in github_snap.pulls:
        story = _match_pr_story(pr, known_stories, pr_to_story, branch_prefix) or f"PR#{pr.get('number')}"
        sha = ((pr.get("head") or {}).get("sha") if isinstance(pr.get("head"), dict) else None) or ""
        sha = sha.strip()
        if sha and sha in ci_intervals_by_sha:
            ci_dur = merge_intervals(ci_intervals_by_sha[sha])
            if ci_dur > 0:
                story_ci_seconds[story] = story_ci_seconds.get(story, 0.0) + ci_dur
            latest_ci_end = max(e for _, e in ci_intervals_by_sha[sha])
            prev_end = story_ci_end.get(story)
            if prev_end is None or latest_ci_end > prev_end:
                story_ci_end[story] = latest_ci_end
        if sha and sha in earliest_fail_by_sha:
            prev_fail = story_ci_fail_ts.get(story)
            if prev_fail is None or earliest_fail_by_sha[sha] < prev_fail:
                story_ci_fail_ts[story] = earliest_fail_by_sha[sha]

        merged_ts = parse_timestamp(pr.get("merged_at"))
        if merged_ts is not None:
            delivered_story_norms.add(_norm_key(story))
            head = pr.get("head") if isinstance(pr.get("head"), dict) else {}
            branch_ref = str(head.get("ref") or "").strip()
            if branch_ref:
                delivered_story_norms.add(_norm_key(_strip_branch_prefix(branch_ref, branch_prefix)))
            if window.start_ts <= merged_ts <= window.end_ts:
                prev_pr = merged_prs_by_story.get(story)
                prev_m = parse_timestamp(prev_pr.get("merged_at")) if prev_pr else None
                if prev_m is None or merged_ts > prev_m:
                    merged_prs_by_story[story] = pr
        elif str(pr.get("state") or "").strip().lower() == "open":
            open_pr_stories.add(story)

    # Per-story build and Sortie-review run durations in the window.
    story_build_seconds: dict[str, float] = {}
    story_review_run_seconds: dict[str, float] = {}
    story_last_build_end: dict[str, float] = {}
    story_first_run_start: dict[str, float] = {}
    story_last_succeeded_end: dict[str, float] = {}
    sortie_merged_end: dict[str, float] = {}

    for story, runs in all_runs_by_story.items():
        for r in runs:
            s = parse_timestamp(r.get("started_at"))
            if s is not None:
                prev = story_first_run_start.get(story)
                if prev is None or s < prev:
                    story_first_run_start[story] = s
            outcome = r.get("issue_outcome")
            if isinstance(outcome, dict) and str(outcome.get("kind") or "").strip().lower() == "merged":
                delivered_story_norms.add(_norm_key(story))
                obs_ts = parse_timestamp(outcome.get("observed_at"))
                if obs_ts is not None and window.start_ts <= obs_ts <= window.end_ts:
                    prev_m = sortie_merged_end.get(story)
                    if prev_m is None or obs_ts > prev_m:
                        sortie_merged_end[story] = obs_ts

    for r in window_runs:
        story = str(r.get("issue_identifier") or "").strip()
        if not story:
            continue
        start = parse_timestamp(r.get("started_at"))
        end = parse_timestamp(r.get("completed_at"))
        status = str(r.get("status") or "").strip().lower()
        if status == "ci_failed":
            continue
        if start is not None and end is not None and end >= start:
            dur = end - start
            p = phase_of(r)
            if p == "review":
                story_review_run_seconds[story] = story_review_run_seconds.get(story, 0.0) + dur
            else:
                story_build_seconds[story] = story_build_seconds.get(story, 0.0) + dur
                prev_b = story_last_build_end.get(story)
                if prev_b is None or end > prev_b:
                    story_last_build_end[story] = end
            if status in _SUCCEEDED_STATUSES and window.start_ts <= end <= window.end_ts:
                prev_s = story_last_succeeded_end.get(story)
                if prev_s is None or end > prev_s:
                    story_last_succeeded_end[story] = end

    # 1. Story Cycle Time
    story_cycles: list[tuple[str, float]] = []
    completed_story_ids: set[str] = set()

    # Completed via merged GitHub PR in window
    for story, pr in sorted(merged_prs_by_story.items()):
        merged_ts = parse_timestamp(pr.get("merged_at"))
        if merged_ts is None:
            continue
        created_ts = parse_timestamp(pr.get("created_at"))
        start_candidates = [t for t in (story_first_run_start.get(story), created_ts) if t is not None]
        if not start_candidates:
            continue
        start_ts = min(start_candidates)
        cycle_sec = max(0.0, merged_ts - start_ts)
        story_cycles.append((story, cycle_sec))
        completed_story_ids.add(story)

    # Completed via Sortie recorded merge outcome in window (when GitHub PR was not already counted)
    for story, end_ts in sorted(sortie_merged_end.items()):
        if story in completed_story_ids:
            continue
        start_ts = story_first_run_start.get(story)
        if start_ts is None:
            continue
        cycle_sec = max(0.0, end_ts - start_ts)
        story_cycles.append((story, cycle_sec))
        completed_story_ids.add(story)

    # Completed via Sortie succeeded run in window (when no merged PR / open PR / live state remains)
    active_story_ids = {
        str(r.get("issue_identifier") or "").strip()
        for key in ("running", "retrying", "pending_reactions", "between_stages", "parked", "budget_exhausted")
        for r in ((sortie_snap.state or {}).get(key) or [])
        if isinstance(r, dict) and r.get("issue_identifier")
    } | open_pr_stories
    for story, end_ts in sorted(story_last_succeeded_end.items()):
        if story in completed_story_ids or story in active_story_ids:
            continue
        start_ts = story_first_run_start.get(story)
        if start_ts is None:
            continue
        cycle_sec = max(0.0, end_ts - start_ts)
        story_cycles.append((story, cycle_sec))
        completed_story_ids.add(story)

    cycle_values = [sec for _, sec in story_cycles]
    cycle_time = {
        "count": len(cycle_values),
        "median_seconds": _round_opt(percentile(cycle_values, 50), 2),
        "p90_seconds": _round_opt(percentile(cycle_values, 90), 2),
        "min_seconds": _round_opt(min(cycle_values), 2) if cycle_values else None,
        "max_seconds": _round_opt(max(cycle_values), 2) if cycle_values else None,
    }

    # 2. Phase Duration Split (build vs ci vs review)
    review_durations: list[float] = []
    review_counted_stories: set[str] = set()
    for story, pr in sorted(merged_prs_by_story.items()):
        merged_ts = parse_timestamp(pr.get("merged_at"))
        if merged_ts is None:
            continue
        ci_end = story_ci_end.get(story)
        build_end = story_last_build_end.get(story)
        created_ts = parse_timestamp(pr.get("created_at"))
        review_start: float | None = None
        if ci_end is not None and ci_end <= merged_ts:
            review_start = ci_end
        elif build_end is not None and build_end <= merged_ts:
            review_start = build_end
        elif created_ts is not None and created_ts <= merged_ts:
            review_start = created_ts
        if review_start is not None:
            wait_sec = max(0.0, merged_ts - review_start)
            review_durations.append(max(wait_sec, story_review_run_seconds.get(story, 0.0)))
            review_counted_stories.add(story)
    for story, dur in sorted(story_review_run_seconds.items()):
        if story not in review_counted_stories and dur > 0:
            review_durations.append(dur)

    build_samples = [v for v in story_build_seconds.values() if v > 0]
    ci_samples = [v for v in story_ci_seconds.values() if v > 0]
    # Fallback: if standalone workflow runs exist without PR mapping, still capture CI duration samples.
    if not ci_samples and ci_jobs:
        ci_samples = [float(j["median_seconds"]) for j in ci_jobs if j.get("median_seconds")]

    build_med = percentile(build_samples, 50)
    ci_med = percentile(ci_samples, 50)
    review_med = percentile(review_durations, 50)

    present_medians = [m for m in (build_med, ci_med, review_med) if m is not None]
    observed_total_med = sum(present_medians) if present_medians else None

    def _phase_entry(samples: list[float], med: float | None) -> dict[str, Any]:
        if med is None:
            return {"sample_count": 0, "median_seconds": None, "p90_seconds": None, "share_pct": None}
        share = round((med / observed_total_med) * 100.0, 2) if observed_total_med and observed_total_med > 0 else 0.0
        return {
            "sample_count": len(samples),
            "median_seconds": round(med, 2),
            "p90_seconds": _round_opt(percentile(samples, 90), 2),
            "share_pct": share,
        }

    missing_phases = [
        name
        for name, med in (("build", build_med), ("ci", ci_med), ("review", review_med))
        if med is None
    ]
    phase_split = {
        "complete": len(missing_phases) == 0,
        "missing_phases": missing_phases,
        "observed_total_median_seconds": _round_opt(observed_total_med, 2),
        "build": _phase_entry(build_samples, build_med),
        "ci": _phase_entry(ci_samples, ci_med),
        "review": _phase_entry(review_durations, review_med),
    }

    # 3. Retry / Rework Rate
    total_runs = len(window_runs)
    succeeded_runs = 0
    failed_runs = 0
    stopped_runs = 0
    ci_retry_runs = 0
    story_run_stats: dict[str, dict[str, int]] = {}

    for r in window_runs:
        story = str(r.get("issue_identifier") or "").strip() or "unknown"
        st_rec = story_run_stats.setdefault(
            story, {"total_runs": 0, "failed_runs": 0, "stopped_runs": 0, "ci_retry_runs": 0}
        )
        st_rec["total_runs"] += 1
        status = str(r.get("status") or "").strip().lower()
        if status in _SUCCEEDED_STATUSES:
            succeeded_runs += 1
        elif status in _FAILED_STATUSES:
            failed_runs += 1
            st_rec["failed_runs"] += 1
        elif status in _STOPPED_STATUSES:
            stopped_runs += 1
            st_rec["stopped_runs"] += 1

        if _is_ci_retry_run(r, story_ci_fail_ts.get(story)):
            ci_retry_runs += 1
            st_rec["ci_retry_runs"] += 1

    most_retried = [
        {"story": story, **stats}
        for story, stats in sorted(
            story_run_stats.items(),
            key=lambda kv: (-kv[1]["total_runs"], -kv[1]["failed_runs"], -kv[1]["ci_retry_runs"], kv[0]),
        )
        if stats["total_runs"] >= 2
    ][: max(1, top)]

    completed_count = len(completed_story_ids)
    raw_retrying = (sortie_snap.state or {}).get("retrying") if sortie_snap.state is not None else None
    retrying_now = len([r for r in raw_retrying if isinstance(r, dict)]) if isinstance(raw_retrying, list) else 0

    retry_rework = {
        "total_runs": total_runs,
        "completed_stories": completed_count,
        "runs_per_completed_story": round(total_runs / completed_count, 2) if completed_count > 0 else None,
        "succeeded_runs": succeeded_runs,
        "failed_runs": failed_runs,
        "stopped_runs": stopped_runs,
        "ci_retry_runs": ci_retry_runs,
        "succeeded_ratio": round(succeeded_runs / total_runs, 4) if total_runs > 0 else None,
        "failed_ratio": round(failed_runs / total_runs, 4) if total_runs > 0 else None,
        "stopped_ratio": round(stopped_runs / total_runs, 4) if total_runs > 0 else None,
        "ci_retry_ratio": round(ci_retry_runs / total_runs, 4) if total_runs > 0 else None,
        "retrying_now": retrying_now,
        "most_retried_stories": most_retried,
    }

    # 4. Worker Slot Utilization
    worker_utilization = _compute_worker_utilization(sortie_snap, window)

    # 5. Queue Depth
    queue_depth = _compute_queue_depth(store_snap, sortie_snap, delivered_story_norms)

    # 6. Ranked Top Choke Points
    choke_points = _rank_choke_points(
        sortie=sortie_snap,
        cycle_time=cycle_time,
        story_cycles=story_cycles,
        phase_split=phase_split,
        retry_rework=retry_rework,
        worker_utilization=worker_utilization,
        queue_depth=queue_depth,
        ci_jobs=ci_jobs,
        openobserve=oo_snap.summary,
        top=top,
    )

    subscription_quotas: list[dict[str, Any]] | None = None
    billing_modes: dict[str, dict[str, Any]] | None = None
    acp_breaker: dict[str, Any] | None = None
    if egress is not None or acp_gateway is not None:
        merged_quotas: list[dict[str, Any]] = []
        if egress is not None:
            merged_quotas.extend(egress.subscription_quotas)
        if acp_gateway is not None:
            merged_quotas.extend(acp_gateway.subscription_quotas)
            acp_breaker = acp_gateway.breaker
        merged_quotas.sort(key=lambda q: (q.get("source", ""), q["provider"], q["account"], q["model"]))
        subscription_quotas = merged_quotas
        billing_modes = merge_billing_modes(
            egress.billing_modes if egress is not None else {},
            acp_gateway.billing_modes if acp_gateway is not None else {},
        )
        if not billing_modes:
            run_bm = _billing_modes_from_runs(window_runs)
            if run_bm:
                billing_modes = run_bm
    else:
        run_bm = _billing_modes_from_runs(window_runs)
        sortie_quotas = extract_subscription_quotas(sortie_snap.state, source="sortie")
        if run_bm or sortie_quotas:
            billing_modes = run_bm
            subscription_quotas = sortie_quotas

    return Scorecard(
        window=window,
        generated_at=(generated_at or window.end).astimezone(UTC),
        sources=sources,
        warnings=warnings,
        cycle_time=cycle_time,
        phase_split=phase_split,
        retry_rework=retry_rework,
        worker_utilization=worker_utilization,
        queue_depth=queue_depth,
        ci_jobs=ci_jobs,
        openobserve=oo_snap.summary,
        choke_points=choke_points,
        subscription_quotas=subscription_quotas,
        billing_modes=billing_modes,
        acp_breaker=acp_breaker,
    )


async def collect_metrics(
    config: MetricsConfig,
    *,
    now: datetime | None = None,
    sortie_client: SortieClient | None = None,
    github_client: GitHubClient | None = None,
    openobserve_client: httpx.AsyncClient | None = None,
    egress_client: EgressClient | None = None,
    acp_gateway_client: ACPGatewayClient | None = None,
    approvals: Mapping[str, str] | None = None,
    key_types: tuple[str, ...] | None = None,
) -> Scorecard:
    """Collect from all configured sources asynchronously and return a :class:`Scorecard`."""
    window = parse_since(config.since, now=now)

    own_sortie: SortieClient | None = None
    own_github: GitHubClient | None = None
    own_egress: EgressClient | None = None
    own_acp_gateway: ACPGatewayClient | None = None

    effective_sortie = sortie_client
    if effective_sortie is None and config.sortie_url.strip():
        own_sortie = SortieClient(config.sortie_url.strip().rstrip("/"), config.sortie_token.strip())
        effective_sortie = own_sortie

    has_github_token = bool(config.github_token.strip()) or github_client is not None
    explicit_repo = config.repo.strip()
    effective_github = github_client
    if effective_github is None and config.github_token.strip():
        api_url = (config.github_api_url.strip() or "https://api.github.com").rstrip("/")
        own_github = GitHubClient(api_url, config.github_token.strip())
        effective_github = own_github

    effective_egress = egress_client
    if effective_egress is None and config.egress_url.strip():
        tok = config.egress_token.strip() or config.sortie_token.strip()
        own_egress = EgressClient(config.egress_url.strip().rstrip("/"), tok)
        effective_egress = own_egress

    effective_acp = acp_gateway_client
    if effective_acp is None and config.acp_gateway_url.strip():
        tok = config.acp_gateway_token.strip() or config.egress_token.strip() or config.sortie_token.strip()
        own_acp_gateway = ACPGatewayClient(config.acp_gateway_url.strip().rstrip("/"), tok)
        effective_acp = own_acp_gateway

    egress_snap: EgressSnapshot | None = None
    acp_snap: ACPGatewaySnapshot | None = None

    try:
        sortie_task = fetch_sortie(
            effective_sortie,
            window,
            sortie_url=config.sortie_url.strip(),
            run_limit=config.run_limit,
        )
        oo_task = fetch_openobserve(
            config.openobserve_url.strip(),
            window,
            org=config.openobserve_org,
            stream=config.openobserve_stream,
            user=config.openobserve_user,
            password=config.openobserve_password,
            token=config.openobserve_token,
            client=openobserve_client,
        )
        store_task = asyncio.to_thread(
            load_spec_store_snapshot,
            config.store_path.strip() or None,
            root_key=config.plan_root_key.strip() or None,
            approvals=approvals,
            key_types=key_types,
        )

        async def _maybe_egress() -> EgressSnapshot | None:
            if effective_egress is None:
                return None
            return await fetch_egress_usage(effective_egress, egress_url=config.egress_url.strip())

        async def _maybe_acp() -> ACPGatewaySnapshot | None:
            if effective_acp is None:
                return None
            return await fetch_acp_gateway_status(effective_acp, acp_gateway_url=config.acp_gateway_url.strip())

        if explicit_repo or not has_github_token:
            github_task = fetch_github(
                effective_github,
                explicit_repo,
                window,
                has_token=has_github_token,
            )
            sortie_snap, github_snap, oo_snap, store_snap, egress_snap, acp_snap = await asyncio.gather(
                sortie_task, github_task, oo_task, store_task, _maybe_egress(), _maybe_acp()
            )
        else:
            sortie_snap, oo_snap, store_snap, egress_snap, acp_snap = await asyncio.gather(
                sortie_task, oo_task, store_task, _maybe_egress(), _maybe_acp()
            )
            discovered_repos = _discover_repos_from_sortie(sortie_snap)
            if discovered_repos:
                repo_snaps = await asyncio.gather(
                    *(
                        fetch_github(
                            effective_github,
                            r,
                            window,
                            has_token=has_github_token,
                        )
                        for r in discovered_repos
                    )
                )
                github_snap = _merge_github_snapshots(repo_snaps)
            else:
                github_snap = await fetch_github(
                    effective_github,
                    "",
                    window,
                    has_token=has_github_token,
                )
    finally:
        if own_sortie is not None:
            await own_sortie.aclose()
        if own_github is not None:
            await own_github.aclose()
        if own_egress is not None:
            await own_egress.aclose()
        if own_acp_gateway is not None:
            await own_acp_gateway.aclose()

    return compute_scorecard(
        window,
        sortie=sortie_snap,
        github=github_snap,
        spec_store=store_snap,
        openobserve=oo_snap,
        egress=egress_snap,
        acp_gateway=acp_snap,
        branch_prefix=config.branch_prefix,
        top=config.top,
        generated_at=window.end,
    )
