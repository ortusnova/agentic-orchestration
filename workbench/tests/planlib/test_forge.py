"""The forge's facts (spec store plan-decisions-in-git, design D6, D10),
against fake GitHub and Forgejo APIs."""

from __future__ import annotations

import httpx
import pytest
import yaml

from planlib.forge import (
    ForgeError,
    Forgejo,
    GitHub,
    forge_from_env,
    identifier,
    plan_key_of,
    read_facts,
    story_trailers,
)
from planlib.store import load_store
from tests.conftest import breakdown, deliverable


def fake(
    branches: dict[str, list[str]],
    pulls: dict[str, list[dict]],
    fail: bool = False,
    commits: dict[tuple[str, str], str] | None = None,
) -> GitHub:
    commits = commits or {}

    def handle(request: httpx.Request) -> httpx.Response:
        if fail:
            raise httpx.ConnectError("down")
        parts = request.url.path.split("/")   # /repos/<owner>/<repo>/<what>/...
        repo, what = f"{parts[2]}/{parts[3]}", parts[4]
        if what == "branches":
            return httpx.Response(200, json=[{"name": b} for b in branches.get(repo, [])])
        if what == "commits" and len(parts) >= 6:
            sha = parts[5]
            return httpx.Response(200, json={"sha": sha, "commit": {"message": commits.get((repo, sha), "")}})
        return httpx.Response(200, json=pulls.get(repo, []))
    return GitHub(transport=httpx.MockTransport(handle))


def fake_forgejo(
    branches: dict[str, list[str]],
    pulls: dict[str, list[dict]],
    *,
    commits: dict[tuple[str, str], str] | None = None,
    api_url: str = "https://forgejo.example",
    token: str = "fj-tok",
    expected_auth: str | None = "token fj-tok",
    fail: bool = False,
) -> Forgejo:
    commits = commits or {}

    def handle(request: httpx.Request) -> httpx.Response:
        if fail:
            raise httpx.ConnectError("forgejo down")
        if expected_auth is not None:
            assert request.headers.get("authorization") == expected_auth
        # /api/v1/repos/<owner>/<repo>/<what>...
        parts = request.url.path.split("/")
        assert parts[1:4] == ["api", "v1", "repos"], request.url.path
        repo, what = f"{parts[4]}/{parts[5]}", parts[6]
        if what == "branches":
            page = int(request.url.params.get("page", "1"))
            limit = int(request.url.params.get("limit", "50"))
            items = [{"name": b} for b in branches.get(repo, [])]
            start = (page - 1) * limit
            return httpx.Response(200, json=items[start : start + limit])
        if what == "git" and len(parts) >= 9 and parts[7] == "commits":
            sha = parts[8]
            return httpx.Response(200, json={"sha": sha, "commit": {"message": commits.get((repo, sha), "")}})
        if what == "pulls":
            page = int(request.url.params.get("page", "1"))
            limit = int(request.url.params.get("limit", "50"))
            items = pulls.get(repo, [])
            start = (page - 1) * limit
            return httpx.Response(200, json=items[start : start + limit])
        return httpx.Response(404, json={"message": "not found"})

    return Forgejo(api_url=api_url, token=token, transport=httpx.MockTransport(handle))


def pr(
    number: int,
    branch: str,
    merged: bool,
    *,
    body: str = "",
    merge_commit_sha: str | None = None,
    forgejo: bool = False,
) -> dict:
    doc: dict = {
        "number": number,
        "head": {"ref": branch},
        "body": body,
        "merged_at": "2026-11-28T00:00:00Z" if merged else None,
    }
    if forgejo:
        doc["merged"] = merged
    if merge_commit_sha is not None:
        doc["merge_commit_sha"] = merge_commit_sha
    return doc


@pytest.fixture
def stores(store):
    store.plan([("billing", [])])
    store.change("billing", breakdown(deliverable("a"), deliverable("b"), deliverable("c", delivered_by=["o/other#4"]),
                                      deliverable("d", repository="side"), repository="main"))
    return store


def test_identifiers_go_both_ways():
    assert identifier("repo-declared-egress/kit-credential-egress-rework") == "repo-declared-egress--kit-credential-egress-rework"
    assert plan_key_of("repo-declared-egress--kit-credential-egress-rework") == "repo-declared-egress/kit-credential-egress-rework"
    assert plan_key_of("ONS-139") is None


def test_story_trailers_parses_single_multiple_and_ignores_inline_prose():
    body = (
        "Summary of change. Mentions Story: billing/nope inline.\r\n\r\n"
        "Story: billing/a\r\n"
        "  story: `billing/b`\n"
        "Story: billing/a\n"
    )
    assert story_trailers(body) == ["billing/a", "billing/b"]
    assert story_trailers(None) == []


def test_started_and_delivered_come_from_branches_and_pull_requests(stores):
    forge = fake({"o/main": ["main", "sortie/billing--a"]},
                 {"o/main": [pr(1, "sortie/billing--b", True)], "o/other": [pr(4, "x", True)]})
    facts = read_facts(load_store(stores.root), {"main": "o/main", "side": "o/side"}, None, forge)
    assert facts.started == {"billing/a", "billing/b"}
    assert facts.delivered == {"billing/b", "billing/c"}


def test_github_story_trailer_in_pr_body_and_merge_commit_derives_delivery(stores):
    forge = fake(
        {},
        {
            "o/main": [
                pr(10, "feat/manual-a", True, body="Shipped feature.\n\nStory: billing/a\n"),
                pr(11, "feat/open-b", False, body="WIP\n\nStory: billing/b\n"),
            ],
            "o/side": [
                pr(12, "feat/manual-d", True, body="No trailer in body", merge_commit_sha="deadbeef1"),
            ],
            "o/other": [pr(4, "x", True)],
        },
        commits={("o/side", "deadbeef1"): "feat(side): wire d\n\nStory: billing/d\n"},
    )
    facts = read_facts(load_store(stores.root), {"main": "o/main", "side": "o/side"}, None, forge)
    # billing/a via PR body trailer, billing/d via merge commit trailer, billing/c via delivered_by;
    # billing/b PR is unmerged so it must NOT be delivered.
    assert facts.delivered == {"billing/a", "billing/c", "billing/d"}


def test_forgejo_derives_delivery_from_branch_trailer_commit_and_delivered_by(store):
    store.plan([("estate", [])])
    store.change(
        "estate",
        breakdown(
            deliverable("from-branch"),
            deliverable("from-body"),
            deliverable("from-commit"),
            deliverable("from-delivered-by", delivered_by=["ortusnova/homelab-estate#99"]),
            deliverable("still-open"),
            repository="homelab-estate",
        ),
    )
    forge = fake_forgejo(
        {"ortusnova/homelab-estate": ["main", "sortie/estate--still-open"]},
        {
            "ortusnova/homelab-estate": [
                pr(1, "sortie/estate--from-branch", True, forgejo=True),
                pr(2, "feat/body", True, body="Done.\n\nStory: estate/from-body", forgejo=True),
                pr(3, "feat/commit", True, merge_commit_sha="cafebabe", forgejo=True),
                pr(4, "sortie/estate--still-open", False, body="Story: estate/still-open", forgejo=True),
                pr(99, "manual/legacy", True, forgejo=True),
            ],
        },
        commits={("ortusnova/homelab-estate", "cafebabe"): "fix: ship\n\nStory: estate/from-commit\n"},
        api_url="https://forgejo.example/api/v1",
    )
    facts = read_facts(
        load_store(store.root),
        {"homelab-estate": "ortusnova/homelab-estate"},
        None,
        forge,
    )
    assert facts.started == {"estate/from-branch", "estate/still-open"}
    assert facts.delivered == {
        "estate/from-branch",
        "estate/from-body",
        "estate/from-commit",
        "estate/from-delivered-by",
    }


def test_forgejo_pagination_and_error_handling(store):
    store.plan([("billing", [])])
    store.change("billing", breakdown(deliverable("a"), deliverable("b"), repository="main"))
    fj = fake_forgejo(
        {"o/main": ["main"]},
        {
            "o/main": [
                pr(1, "feat/p1", True, body="Story: billing/a", forgejo=True),
                pr(2, "feat/p2", True, body="Story: billing/b", forgejo=True),
            ]
        },
    )
    fj.page_size = 1
    facts = read_facts(load_store(store.root), {"main": "o/main"}, None, fj)
    assert facts.delivered == {"billing/a", "billing/b"}

    with pytest.raises(ForgeError, match="Forgejo is unreachable"):
        read_facts(load_store(store.root), {"main": "o/main"}, None, fake_forgejo({}, {}, fail=True))


def test_forge_from_env_selects_forgejo_or_github(monkeypatch):
    for var in ("PLANLIB_FORGE_KIND", "PLANLIB_FORGE_URL", "PLANLIB_FORGEJO_URL", "FORGEJO_URL",
                "PLANLIB_FORGEJO_TOKEN", "FORGEJO_TOKEN", "GITEA_TOKEN",
                "PLANLIB_GITHUB_TOKEN", "GITHUB_TOKEN", "GH_TOKEN"):
        monkeypatch.delenv(var, raising=False)

    monkeypatch.setenv("PLANLIB_FORGE_KIND", "forgejo")
    monkeypatch.setenv("PLANLIB_FORGE_URL", "https://git.homelab.internal")
    monkeypatch.setenv("FORGEJO_TOKEN", "secret-fj")
    client = forge_from_env()
    assert isinstance(client, Forgejo)
    assert client.api_url == "https://git.homelab.internal"
    assert client.token == "secret-fj"

    monkeypatch.delenv("PLANLIB_FORGE_KIND")
    monkeypatch.delenv("PLANLIB_FORGE_URL")
    monkeypatch.setenv("GITHUB_TOKEN", "secret-gh")
    gh = forge_from_env()
    assert isinstance(gh, GitHub)
    assert gh.token == "secret-gh"


def test_an_open_delivered_by_is_not_delivered(stores):
    forge = fake({}, {"o/other": [pr(4, "x", False)]})
    facts = read_facts(load_store(stores.root), {"main": "o/main", "side": "o/side"}, None, forge)
    assert "billing/c" not in facts.delivered


def test_legacy_starts_count(stores):
    path = stores.root / "openspec/decisions/started-legacy.yaml"
    path.parent.mkdir(parents=True)
    path.write_text(yaml.safe_dump({"started": [{"story": "billing/d", "identifier": "ONS-139", "proof": "o/side#154"}]}))
    facts = read_facts(load_store(stores.root), {"main": "o/main", "side": "o/side"}, None, fake({}, {}))
    assert facts.started == {"billing/d"}


def test_an_unreachable_forge_raises(stores):
    with pytest.raises(ForgeError, match="unreachable"):
        read_facts(load_store(stores.root), {"main": "o/main", "side": "o/side"}, None, fake({}, {}, fail=True))


def test_a_repository_without_an_owner_raises(stores):
    with pytest.raises(ForgeError, match="side"):
        read_facts(load_store(stores.root), {"main": "o/main"}, None, fake({}, {}))

