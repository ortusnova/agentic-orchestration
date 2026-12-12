"""Open pull requests against the spec store repository.

Lets Workbench and the ``ao`` CLI surface proposed specs directly from open PRs
before they land on ``main``, paired with the one-step hardware-signed merge
command (``planlib approve-pr`` / ``git merge --no-ff -S``) so merging to
``main`` with an approver's key *is* story approval.
"""

from __future__ import annotations

import asyncio
import os
import re
import subprocess
from pathlib import Path
from typing import Any

from .delivery import GitHubClient, GitHubError
from .projects import ProjectManager

_REMOTE_RE = re.compile(
    r"^(?:https?://[^/]+/|ssh://[^/]+/|git@[^:]+:)(?P<owner>[^/\s]+)/(?P<repo>[^/\s]+?)(?:\.git)?/?$"
)
_CHANGE_PATH_RE = re.compile(r"^openspec/changes/([^/]+)/")
_BREAKDOWN_PATH_RE = re.compile(r"^openspec/changes/([^/]+)/breakdown\.yaml$")


def parse_repo_slug(raw: str) -> tuple[str, str] | None:
    """Parse ``owner/repo`` or a GitHub/Forgejo remote URL into ``(owner, repo)``."""
    val = (raw or "").strip()
    if not val:
        return None
    if "://" not in val and "@" not in val and val.count("/") == 1:
        owner, repo = val.split("/", 1)
        repo = repo[:-4] if repo.endswith(".git") else repo
        if owner and repo:
            return owner, repo
        return None
    m = _REMOTE_RE.match(val)
    if not m:
        return None
    return m.group("owner"), m.group("repo")


def detect_spec_store_repo(store_path: Path | None, configured: str = "") -> tuple[str, str] | None:
    """Determine ``(owner, repo)`` for the spec store from config or git ``origin``."""
    for candidate in (configured, os.environ.get("WORKBENCH_SPEC_STORE_REPO", "")):
        parsed = parse_repo_slug(candidate)
        if parsed is not None:
            return parsed
    if store_path is None or not store_path.is_dir():
        return None
    proc = subprocess.run(
        ["git", "-C", str(store_path), "remote", "get-url", "origin"],
        capture_output=True,
        text=True,
    )
    if proc.returncode != 0:
        return None
    return parse_repo_slug(proc.stdout.strip())


def approve_pr_command(number: int, *, root_key: str = "") -> str:
    """The one-step hardware-signed merge command for a spec PR."""
    cmd = f"planlib approve-pr {int(number)}"
    if root_key:
        cmd += f" --root-key {root_key}"
    return cmd


def _summarize_pr(
    pr: dict[str, Any],
    files: list[dict[str, Any]],
    *,
    repository: str,
    root_key: str = "",
) -> dict[str, Any]:
    number = int(pr.get("number") or 0)
    head = pr.get("head") if isinstance(pr.get("head"), dict) else {}
    base = pr.get("base") if isinstance(pr.get("base"), dict) else {}
    user = pr.get("user") if isinstance(pr.get("user"), dict) else {}
    head_branch = str(head.get("ref") or "")
    head_sha = str(head.get("sha") or "")
    base_branch = str(base.get("ref") or "main")

    changes: set[str] = set()
    breakdowns: set[str] = set()
    for f in files:
        fname = str(f.get("filename") or "")
        m_ch = _CHANGE_PATH_RE.match(fname)
        if m_ch and m_ch.group(1) != "archive":
            changes.add(m_ch.group(1))
        m_bd = _BREAKDOWN_PATH_RE.match(fname)
        if m_bd and m_bd.group(1) != "archive":
            breakdowns.add(m_bd.group(1))

    return {
        "number": number,
        "title": str(pr.get("title") or ""),
        "url": str(pr.get("html_url") or ""),
        "repository": repository,
        "author": str(user.get("login") or ""),
        "draft": bool(pr.get("draft")),
        "head_branch": head_branch,
        "head_sha": head_sha,
        "base_branch": base_branch,
        "updated_at": str(pr.get("updated_at") or ""),
        "changes": sorted(changes),
        "breakdown_changes": sorted(breakdowns),
        "has_breakdown": bool(breakdowns),
        "decision_mode": "signed_merge",
        "approve_command": approve_pr_command(number, root_key=root_key),
        "git_merge_command": f"git merge --no-ff -S origin/{head_branch}" if head_branch else "",
    }


async def list_spec_prs(
    projects: ProjectManager,
    github: GitHubClient,
    *,
    project: str | None = None,
    configured_repo: str = "",
    limit: int = 30,
) -> dict[str, Any]:
    """List open spec-store pull requests for the active project(s)."""
    store_path: Path | None = None
    root_key = ""
    if project:
        rt = projects.get(project)
        store_path = rt.store
        root_key = rt.config.plan_root_key
    else:
        for slug in sorted(projects.runtimes):
            rt = projects.runtimes[slug]
            store_path = rt.store
            root_key = rt.config.plan_root_key
            break

    repo_pair = await asyncio.to_thread(detect_spec_store_repo, store_path, configured_repo)
    if repo_pair is None:
        return {"repository": "", "pulls": [], "total": 0}
    owner, repo = repo_pair
    repo_slug = f"{owner}/{repo}"
    raw_pulls = await github.list_open_pulls(owner, repo, limit=limit)
    pulls: list[dict[str, Any]] = []
    for pr in raw_pulls:
        num = int(pr.get("number") or 0)
        if num <= 0:
            continue
        try:
            files = await github.pull_files(owner, repo, num)
        except GitHubError:
            files = []
        pulls.append(_summarize_pr(pr, files, repository=repo_slug, root_key=root_key))
    return {"repository": repo_slug, "pulls": pulls, "total": len(pulls)}


async def spec_pr_handoff(
    projects: ProjectManager,
    github: GitHubClient,
    number: int,
    *,
    project: str | None = None,
    configured_repo: str = "",
) -> dict[str, Any]:
    """Verify an open spec PR and build its hardware-signed merge handoff payload."""
    store_path: Path | None = None
    root_key = ""
    if project:
        rt = projects.get(project)
        store_path = rt.store
        root_key = rt.config.plan_root_key
    else:
        for slug in sorted(projects.runtimes):
            rt = projects.runtimes[slug]
            store_path = rt.store
            root_key = rt.config.plan_root_key
            break
    repo_pair = await asyncio.to_thread(detect_spec_store_repo, store_path, configured_repo)
    if repo_pair is None:
        raise LookupError("spec store repository is not configured")
    owner, repo = repo_pair
    pr = await github.pull_by_number(owner, repo, number)
    if pr.get("state") != "open":
        raise ValueError(f"spec PR #{number} is {pr.get('state')!r}, not open")
    try:
        files = await github.pull_files(owner, repo, number)
    except GitHubError:
        files = []
    summary = _summarize_pr(pr, files, repository=f"{owner}/{repo}", root_key=root_key)
    return {
        "code": "signed_decisions",
        "message": (
            f"spec PR #{number} is approved by merging it to {summary['base_branch']} with your hardware key; "
            "run the one-step command on your seat"
        ),
        "command": summary["approve_command"],
        "git_merge_command": summary["git_merge_command"],
        "pull": summary,
    }
