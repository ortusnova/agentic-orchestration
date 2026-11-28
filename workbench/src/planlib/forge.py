"""The two facts that come from the forge, not from git (spec store
``plan-decisions-in-git``, design D6 and D10): whether agents started a
story, and whether it was delivered.

A story's branch is ``sortie/<change>--<story>`` (D8). It started when its
repository has that branch or a pull request from it, or when
``openspec/decisions/started-legacy.yaml`` lists it under a tracker
identifier. It is delivered when a pull request from its branch merged, or
when every pull request its ``delivered_by`` names merged.
"""

from __future__ import annotations

import os
import re
import subprocess
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable

import httpx
import yaml

from .decisions import LEGACY_FILE
from .state import Facts
from .store import LoadedStore

BRANCH_PREFIX = "sortie/"
PULL_REF = re.compile(r"^(?P<repo>[^/#\s]+/[^/#\s]+)#(?P<number>[1-9][0-9]*)$")


class ForgeError(Exception):
    """The forge could not be read, so its facts are unknown."""


def identifier(plan_key: str) -> str:
    """A story's identifier: its plan key with ``/`` written as ``--`` (D8)."""
    return plan_key.replace("/", "--")


def plan_key_of(ident: str) -> str | None:
    change, sep, story = ident.partition("--")
    return f"{change}/{story}" if sep and story and "--" not in story else None


@dataclass
class GitHub:
    """Reads branches and pull requests from GitHub's REST API."""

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


def token_from_env() -> str:
    for name in ("PLANLIB_GITHUB_TOKEN", "GITHUB_TOKEN", "GH_TOKEN"):
        if os.environ.get(name):
            return os.environ[name]
    try:
        proc = subprocess.run(["gh", "auth", "token"], capture_output=True, text=True, timeout=10)
    except (OSError, subprocess.TimeoutExpired):
        return ""
    return proc.stdout.strip() if proc.returncode == 0 else ""


def read_facts(store: LoadedStore, repositories: dict[str, str], default: str | None,
               forge: GitHub | None = None) -> Facts:
    """Read the forge's facts for every story. ``repositories`` maps a
    breakdown's repository name to ``owner/repo``; ``default`` is the
    repository of a story that names none. Raises ForgeError when a fact
    cannot be read, so that no caller runs on an unknown delivery."""
    forge = forge or GitHub(token=token_from_env())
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
            if p.get("merged_at"):
                merged_refs.add(f"{repo}#{p.get('number')}")

    started: set[str] = set(_legacy(store.root))
    delivered: set[str] = set()
    for key, repo in stories.items():
        branch = BRANCH_PREFIX + identifier(key)
        from_branch = [p for p in pulls[repo] if (p.get("head") or {}).get("ref") == branch]
        if branch in branches[repo] or from_branch:
            started.add(key)
        if any(p.get("merged_at") for p in from_branch):
            delivered.add(key)
        if delivered_by[key] and all(r in merged_refs for r in delivered_by[key]):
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
