"""Regression and static DRY contract tests for ``workbench.forge_sync``.

Verifies:
1. Cold and warm ``poll_repository`` runs batch commit lookups via ``/commits``
   (O(pages) on cold sync, 0 commit calls on warm no-op polls) instead of N+1
   per-SHA ``/commits/{sha}`` requests on both GitHub and Forgejo.
2. Fallback support for custom test doubles that only implement ``commit_message``.
3. Graceful HTTP 403/429 rate-limit backoff (``Retry-After``, ``X-RateLimit-Reset``,
   and exponential fallback) across ``poll_repository``, ``poll_all``, and ``poll_loop``.
4. Mechanical AST contract blocking any production loop under ``workbench/src/``
   from calling ``commit_message`` directly instead of ``resolve_commit_messages``.
"""

from __future__ import annotations

import ast
import asyncio
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import httpx
import pytest
from planlib.forge import ForgeError, ForgeRateLimitError

from tests.workbench.conftest import make_config
from workbench.execution_store import ExecutionStore
from workbench.forge_sync import ForgeSyncService, IncrementalForgejo, IncrementalGitHub


def _iso(base: datetime, offset_seconds: int) -> str:
    return (base + timedelta(seconds=offset_seconds)).strftime("%Y-%m-%dT%H:%M:%SZ")


def _merged_pr(
    number: int,
    *,
    ts: str,
    branch: str = "feat/unrelated",
    sha: str,
    body: str = "",
) -> dict[str, Any]:
    return {
        "number": number,
        "title": f"PR #{number}",
        "html_url": f"https://github.com/ortusnova/homelab/pull/{number}",
        "merged": True,
        "merged_at": ts,
        "updated_at": ts,
        "head": {"ref": branch},
        "merge_commit_sha": sha,
        "body": body,
    }


def test_poll_repository_batches_250_prs_github_and_makes_zero_commit_calls_on_warm_poll(tmp_path):
    """Cold sync over 250 merged PRs uses O(pages) batch /commits calls (0 per-SHA calls);
    subsequent polls with no new PRs stop on page 1 of /pulls and make 0 commit calls."""
    now = [10000.0]
    exec_store = ExecutionStore(f"sqlite:///{tmp_path / 'gh_batch.db'}", clock=lambda: now[0])
    cfg = make_config(None, home=tmp_path / "wb")

    base_dt = datetime(2026, 12, 1, 0, 0, 0, tzinfo=timezone.utc)
    total_prs = 250
    # GitHub returns closed PRs sorted updated desc (newest first).
    prs_desc = [
        _merged_pr(
            i,
            ts=_iso(base_dt, i * 60),
            branch="sortie/infra--dns" if i == 10 else f"feat/pr-{i}",
            sha=f"ghsha{i:04d}",
            body="",
        )
        for i in range(total_prs, 0, -1)
    ]
    commits_desc = [
        {
            "sha": f"ghsha{i:04d}",
            "commit": {
                "message": (
                    "feat: wire router\n\nStory: infra/router\n"
                    if i == 175
                    else f"chore: merge pr {i}"
                )
            },
        }
        for i in range(total_prs, 0, -1)
    ]

    pull_pages: list[int] = []
    commit_list_pages: list[int] = []
    commit_single_shas: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        parts = request.url.path.split("/")
        what = parts[4]
        if what == "pulls":
            page = int(request.url.params.get("page", "1"))
            per_page = int(request.url.params.get("per_page", "100"))
            pull_pages.append(page)
            start = (page - 1) * per_page
            chunk = prs_desc[start : start + per_page]
            headers = {}
            if start + per_page < len(prs_desc):
                headers["Link"] = (
                    f'<https://api.github.com/repos/ortusnova/homelab/pulls?state=closed'
                    f'&sort=updated&direction=desc&per_page={per_page}&page={page + 1}>; rel="next"'
                )
            return httpx.Response(200, json=chunk, headers=headers)
        if what == "commits" and len(parts) == 5:
            page = int(request.url.params.get("page", "1"))
            per_page = int(request.url.params.get("per_page", "100"))
            commit_list_pages.append(page)
            start = (page - 1) * per_page
            chunk = commits_desc[start : start + per_page]
            headers = {}
            if start + per_page < len(commits_desc):
                headers["Link"] = (
                    f'<https://api.github.com/repos/ortusnova/homelab/commits'
                    f'?per_page={per_page}&page={page + 1}>; rel="next"'
                )
            return httpx.Response(200, json=chunk, headers=headers)
        if what == "commits" and len(parts) >= 6:
            commit_single_shas.append(parts[5])
            return httpx.Response(200, json={"sha": parts[5], "commit": {"message": ""}})
        return httpx.Response(404)

    client = IncrementalGitHub(token="tok", transport=httpx.MockTransport(handler))
    svc = ForgeSyncService(exec_store, config=cfg, forge=client, clock=lambda: now[0])

    # 1. Cold sync across 250 historical PRs: O(pages) = 3 commit batch pages, 0 per-SHA calls!
    res1 = svc.poll_repository("ortusnova/homelab")
    assert res1["checked_pulls"] == 250
    assert res1["created_count"] == 2
    assert exec_store.delivered_plan_keys() == {"infra/dns", "infra/router"}
    assert pull_pages == [1, 2, 3]
    assert commit_list_pages == [1, 2, 3]
    assert commit_single_shas == []
    st1 = exec_store.get_sync_state("github", "ortusnova/homelab")
    assert st1 is not None
    assert st1["last_pr_number"] == 250
    assert st1["cursor_updated_at"] == _iso(base_dt, 250 * 60)

    # 2. Warm poll with no new PRs: stops on page 1 of /pulls and makes ZERO commit calls!
    pull_pages.clear()
    commit_list_pages.clear()
    commit_single_shas.clear()
    now[0] += 60.0
    res2 = svc.poll_repository("ortusnova/homelab")
    assert res2["checked_pulls"] == 0
    assert res2["created_count"] == 0
    assert pull_pages == [1]
    assert commit_list_pages == []
    assert commit_single_shas == []

    # 3. One new PR merges: stops on page 1 of /pulls, resolves in 1 batch page (0 per-SHA calls).
    ts_251 = _iso(base_dt, 251 * 60)
    prs_desc.insert(0, _merged_pr(251, ts=ts_251, sha="ghsha0251"))
    commits_desc.insert(0, {"sha": "ghsha0251", "commit": {"message": "feat: add switch\n\nStory: infra/switch\n"}})
    pull_pages.clear()
    commit_list_pages.clear()
    commit_single_shas.clear()
    now[0] += 60.0
    res3 = svc.poll_repository("ortusnova/homelab")
    assert res3["checked_pulls"] == 1
    assert res3["created_count"] == 1
    assert exec_store.delivered_plan_keys() == {"infra/dns", "infra/router", "infra/switch"}
    assert pull_pages == [1]
    assert commit_list_pages == [1]
    assert commit_single_shas == []
    assert exec_store.get_sync_state("github", "ortusnova/homelab")["last_pr_number"] == 251
    exec_store.close()


def test_poll_repository_batches_forgejo_prs_and_makes_zero_commit_calls_on_warm_poll(tmp_path):
    now = [20000.0]
    exec_store = ExecutionStore(f"sqlite:///{tmp_path / 'fj_batch.db'}", clock=lambda: now[0])
    cfg = make_config(None, home=tmp_path / "wb")

    base_dt = datetime(2026, 12, 2, 0, 0, 0, tzinfo=timezone.utc)
    total_prs = 120
    prs_desc = [
        _merged_pr(i, ts=_iso(base_dt, i * 60), sha=f"fjsha{i:04d}")
        for i in range(total_prs, 0, -1)
    ]
    commits_desc = [
        {
            "sha": f"fjsha{i:04d}",
            "commit": {"message": "Story: estate/cnpg" if i == 42 else f"chore {i}"},
        }
        for i in range(total_prs, 0, -1)
    ]

    pull_pages: list[int] = []
    commit_list_pages: list[int] = []
    commit_single_shas: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        parts = request.url.path.split("/")
        what = parts[6]
        page = int(request.url.params.get("page", "1"))
        limit = int(request.url.params.get("limit", "50"))
        start = (page - 1) * limit
        if what == "pulls":
            pull_pages.append(page)
            return httpx.Response(200, json=prs_desc[start : start + limit])
        if what == "commits":
            commit_list_pages.append(page)
            return httpx.Response(200, json=commits_desc[start : start + limit])
        if what == "git" and len(parts) >= 9 and parts[7] == "commits":
            commit_single_shas.append(parts[8])
            return httpx.Response(200, json={"sha": parts[8], "commit": {"message": ""}})
        return httpx.Response(404)

    fj = IncrementalForgejo(
        api_url="https://git.homelab.internal",
        token="fj-tok",
        transport=httpx.MockTransport(handler),
    )
    svc = ForgeSyncService(exec_store, config=cfg, forge=fj, forge_kind="forgejo", clock=lambda: now[0])

    res1 = svc.poll_repository("ortusnova/homelab-estate")
    assert res1["checked_pulls"] == 120
    assert res1["created_count"] == 1
    assert exec_store.delivered_plan_keys() == {"estate/cnpg"}
    assert pull_pages == [1, 2, 3]
    assert commit_list_pages == [1, 2, 3]
    assert commit_single_shas == []

    pull_pages.clear()
    commit_list_pages.clear()
    now[0] += 60.0
    res2 = svc.poll_repository("ortusnova/homelab-estate")
    assert res2["checked_pulls"] == 0
    assert res2["created_count"] == 0
    assert pull_pages == [1]
    assert commit_list_pages == []
    assert commit_single_shas == []
    exec_store.close()


def test_poll_repository_fallback_for_commit_message_only_test_double(tmp_path):
    """Custom forge doubles implementing only pulls() + commit_message() remain supported
    and preserve partial oldest-to-newest cursor progress on transient failures."""
    now = [30000.0]
    exec_store = ExecutionStore(f"sqlite:///{tmp_path / 'fallback.db'}", clock=lambda: now[0])
    cfg = make_config(None, home=tmp_path / "wb")

    fail_second = [True]
    calls: list[str] = []

    class _LegacyDouble:
        def pulls(self, repo: str) -> list[dict[str, Any]]:
            return [
                _merged_pr(2, ts="2026-12-10T12:05:00Z", sha="sha-2"),
                _merged_pr(1, ts="2026-12-10T12:00:00Z", sha="sha-1"),
            ]

        def commit_message(self, repo: str, sha: str) -> str:
            calls.append(sha)
            if sha == "sha-2" and fail_second[0]:
                fail_second[0] = False
                raise ForgeError("transient 502")
            return "Story: ops/one" if sha == "sha-1" else "Story: ops/two"

    svc = ForgeSyncService(exec_store, config=cfg, forge=_LegacyDouble(), clock=lambda: now[0])

    with pytest.raises(ForgeError, match="transient 502"):
        svc.poll_repository("org/app")
    assert exec_store.delivered_plan_keys() == {"ops/one"}
    st1 = exec_store.get_sync_state("github", "org/app")
    assert st1["last_pr_number"] == 1
    assert "transient 502" in st1["last_error"]

    calls.clear()
    now[0] += 60.0
    res2 = svc.poll_repository("org/app")
    assert res2["created_count"] == 1
    assert calls == ["sha-2"]
    assert exec_store.delivered_plan_keys() == {"ops/one", "ops/two"}
    assert exec_store.get_sync_state("github", "org/app")["last_pr_number"] == 2
    exec_store.close()


def test_rate_limit_403_reset_header_backs_off_across_repos_and_recovers(tmp_path):
    """HTTP 403 rate limit with X-RateLimit-Remaining: 0 and X-RateLimit-Reset immediately
    halts remaining repos in poll_all, suppresses tight retries, and recovers after reset."""
    now = [50000.0]
    reset_ts = int(now[0] + 900)
    exec_store = ExecutionStore(f"sqlite:///{tmp_path / 'rl403.db'}", clock=lambda: now[0])
    cfg = make_config(
        None,
        home=tmp_path / "wb",
        plan_repositories={
            "homelab": "ortusnova/homelab",
            "estate": "ortusnova/homelab-estate",
            "ao": "ortusnova/agentic-orchestration",
        },
    )

    requests_seen: list[str] = []
    rate_limited = [True]

    def handler(request: httpx.Request) -> httpx.Response:
        requests_seen.append(request.url.path)
        if rate_limited[0]:
            return httpx.Response(
                403,
                headers={
                    "X-RateLimit-Remaining": "0",
                    "X-RateLimit-Reset": str(reset_ts),
                },
                json={"message": "API rate limit exceeded"},
            )
        return httpx.Response(200, json=[])

    client = IncrementalGitHub(token="tok", transport=httpx.MockTransport(handler))
    svc = ForgeSyncService(exec_store, config=cfg, forge=client, clock=lambda: now[0])

    # First poll_all: repo 1 hits 403 rate limit -> repos 2 & 3 are skipped with ZERO extra HTTP calls!
    res1 = svc.poll_all()
    assert len(requests_seen) == 1
    assert res1[0]["rate_limited"] is True
    assert res1[1]["skipped"] is True and res1[1]["rate_limited"] is True
    assert res1[2]["skipped"] is True and res1[2]["rate_limited"] is True
    assert svc.rate_limit_remaining("github") == pytest.approx(900.0)
    assert svc._next_poll_delay(60.0) == pytest.approx(900.0)

    # 60s and 300s later: still backed off -> ZERO HTTP requests made!
    requests_seen.clear()
    now[0] += 60.0
    res2 = svc.poll_all()
    assert requests_seen == []
    assert all(r.get("skipped") and r.get("rate_limited") for r in res2)
    assert svc._next_poll_delay(60.0) == pytest.approx(840.0)

    now[0] += 240.0
    res3 = svc.poll_all()
    assert requests_seen == []
    assert all(r.get("skipped") and r.get("rate_limited") for r in res3)

    # Once clock passes reset_ts, polling resumes across all 3 repos and clears backoff.
    rate_limited[0] = False
    now[0] = float(reset_ts) + 1.0
    assert svc.rate_limit_remaining("github") == 0.0
    res4 = svc.poll_all()
    assert len(requests_seen) == 3
    assert all("error" not in r and not r.get("skipped") for r in res4)
    assert svc._next_poll_delay(60.0) == 60.0
    exec_store.close()


def test_rate_limit_429_retry_after_exponential_fallback_and_non_rate_limit_403(tmp_path):
    now = [60000.0]
    exec_store = ExecutionStore(f"sqlite:///{tmp_path / 'rl429.db'}", clock=lambda: now[0])
    cfg = make_config(None, home=tmp_path / "wb")

    mode = ["429_retry_after"]
    hits: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        hits.append(request.url.path)
        if mode[0] == "429_retry_after":
            return httpx.Response(429, headers={"Retry-After": "180"}, json={"message": "slow down"})
        if mode[0] == "403_no_headers":
            return httpx.Response(403, json={"message": "You have exceeded a secondary rate limit"})
        if mode[0] == "403_perm":
            return httpx.Response(
                403,
                headers={"X-RateLimit-Remaining": "4995", "X-RateLimit-Reset": str(int(now[0] + 900))},
                json={"message": "Resource not accessible by integration"},
            )
        return httpx.Response(200, json=[])

    client = IncrementalGitHub(token="tok", transport=httpx.MockTransport(handler))
    svc = ForgeSyncService(exec_store, config=cfg, forge=client, clock=lambda: now[0])

    # 1. HTTP 429 with Retry-After: 180
    with pytest.raises(ForgeRateLimitError):
        svc.poll_repository("org/a")
    assert svc.rate_limit_remaining("github") == pytest.approx(180.0)

    # 2. After 181s, consecutive rate-limit with NO headers uses exponential fallback (streak=2 -> 600s)
    now[0] += 181.0
    mode[0] = "403_no_headers"
    with pytest.raises(ForgeRateLimitError):
        svc.poll_repository("org/a")
    assert svc.rate_limit_remaining("github") == pytest.approx(600.0)

    # 3. After backoff expires and a clean poll succeeds, streak resets; permission 403 does NOT trigger backoff.
    now[0] += 601.0
    mode[0] = "ok"
    svc.poll_repository("org/a")
    assert svc.rate_limit_remaining("github") == 0.0

    hits.clear()
    mode[0] = "403_perm"
    res = svc.poll_all(["org/a", "org/b"])
    assert len(hits) == 2  # Both repos attempted; permission error on org/a did NOT back off org/b
    assert all("error" in r and not r.get("rate_limited") for r in res)
    assert svc.rate_limit_remaining("github") == 0.0
    exec_store.close()


@pytest.mark.anyio
async def test_poll_loop_backs_off_on_rate_limit_and_stops_cleanly(tmp_path):
    now = [70000.0]
    exec_store = ExecutionStore(f"sqlite:///{tmp_path / 'loop.db'}", clock=lambda: now[0])
    cfg = make_config(
        None,
        home=tmp_path / "wb",
        plan_repositories={"homelab": "ortusnova/homelab"},
    )
    calls = [0]

    def handler(request: httpx.Request) -> httpx.Response:
        calls[0] += 1
        return httpx.Response(429, headers={"Retry-After": "120"}, json={"message": "rate limit"})

    client = IncrementalGitHub(token="tok", transport=httpx.MockTransport(handler))
    svc = ForgeSyncService(exec_store, config=cfg, forge=client, clock=lambda: now[0])

    stop = asyncio.Event()
    task = asyncio.create_task(svc.poll_loop(1.0, stop))
    # Give poll_loop time to execute its first iteration and enter backoff wait.
    for _ in range(50):
        if calls[0] >= 1 and svc.rate_limit_remaining("github") > 0:
            break
        await asyncio.sleep(0.01)
    assert calls[0] == 1
    assert svc._next_poll_delay(1.0) == pytest.approx(120.0)

    # Stopping the event wakes the long backoff sleep immediately.
    stop.set()
    await asyncio.wait_for(task, timeout=2.0)
    assert calls[0] == 1
    exec_store.close()


def test_static_dry_no_production_loop_calls_commit_message_directly():
    """Mechanical DRY contract: no production module under workbench/src/ may call
    commit_message() inside a loop outside planlib.forge.resolve_commit_messages."""
    src_root = Path(__file__).resolve().parents[2] / "src"
    assert src_root.is_dir()

    loop_types = (ast.For, ast.AsyncFor, ast.While)
    violations: list[str] = []

    for py_file in sorted(src_root.rglob("*.py")):
        rel = py_file.relative_to(src_root).as_posix()
        tree = ast.parse(py_file.read_text(encoding="utf-8"), filename=rel)

        for node in ast.walk(tree):
            if not isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
                continue

            # Track local names bound via getattr(..., "commit_message", ...).
            commit_msg_aliases: set[str] = set()
            for sub in ast.walk(node):
                if isinstance(sub, ast.Assign) and isinstance(sub.value, ast.Call):
                    call = sub.value
                    if (
                        isinstance(call.func, ast.Name)
                        and call.func.id == "getattr"
                        and len(call.args) >= 2
                        and isinstance(call.args[1], ast.Constant)
                        and call.args[1].value == "commit_message"
                    ):
                        for target in sub.targets:
                            if isinstance(target, ast.Name):
                                commit_msg_aliases.add(target.id)

            # Inspect every loop inside this function for .commit_message(...) or alias(...).
            for sub in ast.walk(node):
                if not isinstance(sub, loop_types):
                    continue
                for inner in ast.walk(sub):
                    if not isinstance(inner, ast.Call):
                        continue
                    is_attr_call = (
                        isinstance(inner.func, ast.Attribute)
                        and inner.func.attr == "commit_message"
                    )
                    is_alias_call = (
                        isinstance(inner.func, ast.Name)
                        and inner.func.id in commit_msg_aliases
                    )
                    if is_attr_call or is_alias_call:
                        location = f"{rel}::{node.name}:{inner.lineno}"
                        if rel == "planlib/forge.py" and node.name == "resolve_commit_messages":
                            continue
                        violations.append(location)

    assert violations == [], (
        "Production code must use planlib.forge.resolve_commit_messages() / "
        "forge.commit_messages() instead of calling commit_message() in a loop: "
        + ", ".join(violations)
    )

    # Also verify the single allowed choke point checks commit_messages before falling back.
    forge_src = (src_root / "planlib" / "forge.py").read_text(encoding="utf-8")
    forge_tree = ast.parse(forge_src)
    resolver = next(
        n for n in forge_tree.body if isinstance(n, ast.FunctionDef) and n.name == "resolve_commit_messages"
    )
    resolver_constants = {
        n.value for n in ast.walk(resolver) if isinstance(n, ast.Constant) and isinstance(n.value, str)
    }
    assert "commit_messages" in resolver_constants
    assert "commit_message" in resolver_constants
