"""The two facts that come from the forge, not from git (spec store
``plan-decisions-in-git``, design D6 and D10): whether agents started a
story, and whether it was delivered.

A story's branch is ``sortie/<change>--<story>`` (D8). It started when its
repository has that branch or a pull request from it, or when
``openspec/decisions/started-legacy.yaml`` lists it under a tracker
identifier. It is delivered when a pull request from its branch merged,
when a merged pull request carries a ``Story: <change>/<story>`` trailer
in its body or merged commit message, or when every pull request its
``delivered_by`` names merged.
"""

from __future__ import annotations

import os
import re
import subprocess
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable, Protocol

import httpx
import yaml

from .decisions import LEGACY_FILE
from .state import Facts
from .store import LoadedStore

BRANCH_PREFIX = "sortie/"
PULL_REF = re.compile(r"^(?P<repo>[^/#\s]+/[^/#\s]+)#(?P<number>[1-9][0-9]*)$")
STORY_TRAILER = re.compile(
    r"(?im)^[ \t]*Story:[ \t]*`?([a-z0-9]+(?:-[a-z0-9]+)*/[a-z0-9]+(?:-[a-z0-9]+)*)`?[ \t]*\r?$"
)


class ForgeError(Exception):
    """The forge could not be read, so its facts are unknown."""


class Forge(Protocol):
    """Minimal read-only forge interface for GitHub, Forgejo, or test fakes."""

    def branches(self, repo: str) -> set[str]: ...
    def pulls(self, repo: str) -> list[dict[str, Any]]: ...


def identifier(plan_key: str) -> str:
    """A story's identifier: its plan key with ``/`` written as ``--`` (D8)."""
    return plan_key.replace("/", "--")


def plan_key_of(ident: str) -> str | None:
    change, sep, story = ident.partition("--")
    return f"{change}/{story}" if sep and story and "--" not in story else None


def story_trailers(text: str | None) -> list[str]:
    """Return deduplicated ``<change>/<story>`` keys from ``Story:`` trailers."""
    if not text:
        return []
    return list(dict.fromkeys(m.group(1).lower() for m in STORY_TRAILER.finditer(text)))


def _is_merged(pr: dict[str, Any]) -> bool:
    """Whether a GitHub or Forgejo pull request object represents a merged PR."""
    return bool(pr.get("merged_at")) or pr.get("merged") is True


def _inline_merge_commit_message(pr: dict[str, Any]) -> str:
    mc = pr.get("merge_commit")
    if isinstance(mc, dict) and isinstance(mc.get("message"), str):
        return mc["message"]
    msg = pr.get("merge_commit_message")
    return msg if isinstance(msg, str) else ""


@dataclass
class GitHub:
    """Reads branches, pull requests, and commits from GitHub's REST API."""

    token: str = ""
    api_url: str = "https://api.github.com"
    transport: httpx.BaseTransport | None = None

    def _client(self) -> httpx.Client:
        headers = {"Accept": "application/vnd.github+json", "X-GitHub-Api-Version": "2022-11-28",
                   "User-Agent": "planlib"}
        if self.token:
            headers["Authorization"] = f"Bearer {self.token}"
        return httpx.Client(base_url=self.api_url.rstrip("/"), headers=headers, transport=self.transport, timeout=30.0)

    def _pages(self, client: httpx.Client, path: str, params: dict[str, str]) -> list[dict[str, Any]]:
        out: list[dict[str, Any]] = []
        url: str | None = path
        query: dict[str, str] | None = {**params, "per_page": "100"}
        while url:
            try:
                r = client.get(url, params=query)
            except httpx.HTTPError as exc:
                raise ForgeError(f"GitHub is unreachable: {exc or type(exc).__name__}") from exc
            if r.status_code >= 400:
                raise ForgeError(f"GitHub answered {r.status_code} for {path}")
            body = r.json()
            if not isinstance(body, list):
                raise ForgeError(f"GitHub answered {path} with no list")
            out += [b for b in body if isinstance(b, dict)]
            url = r.links.get("next", {}).get("url")
            query = None
        return out

    def branches(self, repo: str) -> set[str]:
        with self._client() as c:
            return {b["name"] for b in self._pages(c, f"/repos/{repo}/branches", {}) if "name" in b}

    def pulls(self, repo: str) -> list[dict[str, Any]]:
        with self._client() as c:
            return self._pages(c, f"/repos/{repo}/pulls", {"state": "all"})

    def commit_message(self, repo: str, sha: str) -> str:
        path = f"/repos/{repo}/commits/{sha}"
        with self._client() as c:
            try:
                r = c.get(path)
            except httpx.HTTPError as exc:
                raise ForgeError(f"GitHub is unreachable: {exc or type(exc).__name__}") from exc
            if r.status_code >= 400:
                raise ForgeError(f"GitHub answered {r.status_code} for {path}")
            body = r.json()
            if not isinstance(body, dict):
                raise ForgeError(f"GitHub answered {path} with no object")
            commit = body.get("commit")
            if isinstance(commit, dict) and isinstance(commit.get("message"), str):
                return commit["message"]
            return ""


@dataclass
class Forgejo:
    """Reads branches, pull requests, and commits from Forgejo's REST API."""

    api_url: str
    token: str = ""
    transport: httpx.BaseTransport | None = None
    page_size: int = 50

    def _base_url(self) -> str:
        base = self.api_url.rstrip("/")
        return base if base.endswith("/api/v1") else f"{base}/api/v1"

    def _client(self) -> httpx.Client:
        headers = {"Accept": "application/json", "User-Agent": "planlib"}
        if self.token:
            headers["Authorization"] = f"token {self.token}"
        return httpx.Client(base_url=self._base_url(), headers=headers, transport=self.transport, timeout=30.0)

    def _pages(self, client: httpx.Client, path: str, params: dict[str, str]) -> list[dict[str, Any]]:
        out: list[dict[str, Any]] = []
        url: str | None = path
        page = 1
        prev_items: list[dict[str, Any]] | None = None
        query: dict[str, str] | None = {**params, "limit": str(self.page_size), "page": str(page)}
        while url:
            try:
                r = client.get(url, params=query)
            except httpx.HTTPError as exc:
                raise ForgeError(f"Forgejo is unreachable: {exc or type(exc).__name__}") from exc
            if r.status_code >= 400:
                raise ForgeError(f"Forgejo answered {r.status_code} for {path}")
            body = r.json()
            if not isinstance(body, list):
                raise ForgeError(f"Forgejo answered {path} with no list")
            items = [b for b in body if isinstance(b, dict)]
            if not items or (prev_items is not None and items == prev_items):
                break
            out += items
            prev_items = items
            next_url = r.links.get("next", {}).get("url")
            if next_url:
                url = next_url
                query = None
            elif len(body) >= self.page_size:
                page += 1
                url = path
                query = {**params, "limit": str(self.page_size), "page": str(page)}
            else:
                url = None
        return out

    def branches(self, repo: str) -> set[str]:
        with self._client() as c:
            return {b["name"] for b in self._pages(c, f"/repos/{repo}/branches", {}) if "name" in b}

    def pulls(self, repo: str) -> list[dict[str, Any]]:
        with self._client() as c:
            return self._pages(c, f"/repos/{repo}/pulls", {"state": "all"})

    def commit_message(self, repo: str, sha: str) -> str:
        path = f"/repos/{repo}/git/commits/{sha}"
        with self._client() as c:
            try:
                r = c.get(path)
            except httpx.HTTPError as exc:
                raise ForgeError(f"Forgejo is unreachable: {exc or type(exc).__name__}") from exc
            if r.status_code >= 400:
                raise ForgeError(f"Forgejo answered {r.status_code} for {path}")
            body = r.json()
            if not isinstance(body, dict):
                raise ForgeError(f"Forgejo answered {path} with no object")
            commit = body.get("commit")
            if isinstance(commit, dict) and isinstance(commit.get("message"), str):
                return commit["message"]
            return ""


def token_from_env() -> str:
    for name in ("PLANLIB_GITHUB_TOKEN", "GITHUB_TOKEN", "GH_TOKEN"):
        if os.environ.get(name):
            return os.environ[name]
    try:
        proc = subprocess.run(["gh", "auth", "token"], capture_output=True, text=True, timeout=10)
    except (OSError, subprocess.TimeoutExpired):
        return ""
    return proc.stdout.strip() if proc.returncode == 0 else ""


def forgejo_token_from_env() -> str:
    for name in ("PLANLIB_FORGEJO_TOKEN", "FORGEJO_TOKEN", "GITEA_TOKEN"):
        if os.environ.get(name):
            return os.environ[name]
    return ""


def forge_from_env() -> GitHub | Forgejo:
    """Build the configured forge client from environment variables.

    Uses Forgejo when ``PLANLIB_FORGE_KIND=forgejo`` or when ``PLANLIB_FORGE_URL``
    / ``PLANLIB_FORGEJO_URL`` / ``FORGEJO_URL`` points to a non-GitHub host;
    otherwise defaults to GitHub."""
    kind = (os.environ.get("PLANLIB_FORGE_KIND") or "").strip().lower()
    forge_url = (
        os.environ.get("PLANLIB_FORGE_URL")
        or os.environ.get("PLANLIB_FORGEJO_URL")
        or os.environ.get("FORGEJO_URL")
        or ""
    ).strip()
    if kind == "forgejo" or (not kind and forge_url and "github.com" not in forge_url.lower()):
        if not forge_url:
            raise ForgeError("PLANLIB_FORGE_KIND=forgejo requires PLANLIB_FORGE_URL or FORGEJO_URL")
        return Forgejo(api_url=forge_url, token=forgejo_token_from_env())
    api_url = (
        (forge_url if kind == "github" else "")
        or os.environ.get("PLANLIB_GITHUB_API_URL")
        or os.environ.get("GITHUB_API_URL")
        or "https://api.github.com"
    ).strip()
    return GitHub(token=token_from_env(), api_url=api_url)


def read_facts(store: LoadedStore, repositories: dict[str, str], default: str | None,
               forge: Forge | None = None) -> Facts:
    """Read the forge's facts for every story. ``repositories`` maps a
    breakdown's repository name to ``owner/repo``; ``default`` is the
    repository of a story that names none. Raises ForgeError when a fact
    cannot be read, so that no caller runs on an unknown delivery."""
    forge = forge or forge_from_env()
    stories: dict[str, str] = {}      # plan key -> owner/repo
    delivered_by: dict[str, list[str]] = {}
    for change, bd in store.breakdowns.items():
        for d in bd.doc["deliverables"]:
            key = f"{change}/{d['id']}"
            name = d.get("repository") or bd.doc.get("repository")
            repo = repositories.get(name) if name else default
            if repo is None:
                raise ForgeError(f"{key}: no owner/repo is given for repository {name or '(default)'}")
            stories[key] = repo
            delivered_by[key] = list(d.get("delivered_by") or [])

    branches: dict[str, set[str]] = {}
    pulls: dict[str, list[dict[str, Any]]] = {}
    for repo in sorted(set(stories.values()) | {PULL_REF.match(r)["repo"] for rs in delivered_by.values()
                                                for r in rs if PULL_REF.match(r)}):
        branches[repo] = forge.branches(repo)
        pulls[repo] = forge.pulls(repo)

    merged_refs: set[str] = set()
    for repo, ps in pulls.items():
        for p in ps:
            if _is_merged(p):
                merged_refs.add(f"{repo}#{p.get('number')}")

    started: set[str] = set(_legacy(store.root))
    delivered: set[str] = set()
    for key, repo in stories.items():
        branch = BRANCH_PREFIX + identifier(key)
        from_branch = [p for p in pulls[repo] if (p.get("head") or {}).get("ref") == branch]
        if branch in branches[repo] or from_branch:
            started.add(key)
        if any(_is_merged(p) for p in from_branch):
            delivered.add(key)
        if delivered_by[key] and all(r in merged_refs for r in delivered_by[key]):
            delivered.add(key)

    # Also derive delivery from merged PRs carrying `Story: <change>/<story>`
    # trailers in their PR body or merged commit message (GitHub and Forgejo).
    # Pass 1: inspect PR bodies and any inline merge commit messages first.
    pending_commits: list[tuple[str, str]] = []
    for repo, ps in pulls.items():
        for p in ps:
            if not _is_merged(p):
                continue
            for key in story_trailers(p.get("body")):
                if key in stories:
                    delivered.add(key)
            inline_msg = _inline_merge_commit_message(p)
            if inline_msg:
                for key in story_trailers(inline_msg):
                    if key in stories:
                        delivered.add(key)
                continue
            sha = p.get("merge_commit_sha")
            if isinstance(sha, str) and sha:
                pending_commits.append((repo, sha))

    # Pass 2: fetch merge commit messages only if undelivered stories remain.
    commit_reader = getattr(forge, "commit_message", None)
    if pending_commits and callable(commit_reader) and (set(stories) - delivered):
        commit_cache: dict[tuple[str, str], str] = {}
        for repo, sha in pending_commits:
            if not (set(stories) - delivered):
                break
            cache_key = (repo, sha)
            if cache_key not in commit_cache:
                commit_cache[cache_key] = commit_reader(repo, sha)
            for key in story_trailers(commit_cache[cache_key]):
                if key in stories:
                    delivered.add(key)

    return Facts(started=frozenset(started), delivered=frozenset(delivered))


def _legacy(root: Path) -> list[str]:
    """The plan keys that started under a tracker identifier. The file is
    unsigned: an entry can only freeze a story, never release one."""
    path = Path(root) / LEGACY_FILE
    if not path.is_file():
        return []
    doc = yaml.safe_load(path.read_text()) or {}
    return [e["story"] for e in doc.get("started", []) if isinstance(e, dict) and isinstance(e.get("story"), str)]


ReadFacts = Callable[[LoadedStore], Facts]
