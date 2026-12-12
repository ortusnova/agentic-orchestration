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


def test_github_batch_commit_fetch_avoids_n_plus_1_and_caches_shas(store):
    """Regression: 250 merged PRs + 1 permanently undelivered story must use O(pages)
    paginated /commits calls (<= 5, never 250 per-SHA calls), skip already-delivered
    repos, and make 0 commit API calls on subsequent refreshes."""
    store.plan([("ops", [])])
    store.change(
        "ops",
        breakdown(
            deliverable("from-commit", repository="main"),
            deliverable("still-draft", repository="main"),
            deliverable("done-other", repository="other"),
            repository="main",
        ),
    )

    total_prs = 250
    main_prs = [
        pr(i, f"feat/pr-{i}", True, body=f"PR {i}", merge_commit_sha=f"sha{i:04d}")
        for i in range(1, total_prs + 1)
    ]
    main_commits = [
        {
            "sha": f"sha{i:04d}",
            "commit": {
                "message": (
                    "feat: wire story\n\nStory: ops/from-commit\n"
                    if i == 150
                    else f"chore: unrelated pr {i}"
                )
            },
        }
        for i in range(1, total_prs + 1)
    ]
    # 'other' repo has 50 merged PRs, but its only story is already delivered via branch.
    other_prs = [pr(1, "sortie/ops--done-other", True, merge_commit_sha="other0001")] + [
        pr(i, f"feat/other-{i}", True, merge_commit_sha=f"other{i:04d}")
        for i in range(2, 51)
    ]

    commit_list_calls: list[tuple[str, int]] = []
    commit_single_calls: list[tuple[str, str]] = []

    def handle(request: httpx.Request) -> httpx.Response:
        parts = request.url.path.split("/")  # /repos/<owner>/<repo>/<what>/...
        repo, what = f"{parts[2]}/{parts[3]}", parts[4]
        if what == "branches":
            return httpx.Response(200, json=[{"name": "main"}])
        if what == "pulls":
            items = main_prs if repo == "o/main" else other_prs
            page = int(request.url.params.get("page", "1"))
            per_page = int(request.url.params.get("per_page", "100"))
            start = (page - 1) * per_page
            chunk = items[start : start + per_page]
            headers = {}
            if start + per_page < len(items):
                headers["Link"] = f'<https://api.github.com/repos/{repo}/pulls?state=all&per_page={per_page}&page={page + 1}>; rel="next"'
            return httpx.Response(200, json=chunk, headers=headers)
        if what == "commits" and len(parts) == 5:
            page = int(request.url.params.get("page", "1"))
            per_page = int(request.url.params.get("per_page", "100"))
            commit_list_calls.append((repo, page))
            items = main_commits if repo == "o/main" else []
            start = (page - 1) * per_page
            chunk = items[start : start + per_page]
            headers = {}
            if start + per_page < len(items):
                headers["Link"] = f'<https://api.github.com/repos/{repo}/commits?per_page={per_page}&page={page + 1}>; rel="next"'
            return httpx.Response(200, json=chunk, headers=headers)
        if what == "commits" and len(parts) >= 6:
            commit_single_calls.append((repo, parts[5]))
            return httpx.Response(200, json={"sha": parts[5], "commit": {"message": ""}})
        return httpx.Response(404)

    forge = GitHub(transport=httpx.MockTransport(handle))
    loaded = load_store(store.root)

    # First read: paginated batch listing (3 pages of 100 for 250 commits), zero per-SHA calls,
    # and zero commit calls for o/other (which has no undelivered stories).
    facts1 = read_facts(loaded, {"main": "o/main", "other": "o/other"}, None, forge)
    assert facts1.delivered == {"ops/from-commit", "ops/done-other"}
    assert commit_single_calls == []
    assert len(commit_list_calls) == 3
    assert all(repo == "o/main" for repo, _ in commit_list_calls)

    # Second read: all 250 commit SHAs are cached -> 0 commit API calls.
    commit_list_calls.clear()
    commit_single_calls.clear()
    facts2 = read_facts(loaded, {"main": "o/main", "other": "o/other"}, None, forge)
    assert facts2 == facts1
    assert commit_list_calls == []
    assert commit_single_calls == []


def test_github_batch_commit_fetch_stops_early_once_repo_stories_delivered(store):
    store.plan([("ops", [])])
    store.change("ops", breakdown(deliverable("only-one", repository="main"), repository="main"))

    prs = [pr(i, f"feat/p-{i}", True, merge_commit_sha=f"c{i:04d}") for i in range(1, 251)]
    commits = [
        {"sha": f"c{i:04d}", "commit": {"message": "Story: ops/only-one" if i == 5 else f"msg {i}"}}
        for i in range(1, 251)
    ]
    commit_pages: list[int] = []

    def handle(request: httpx.Request) -> httpx.Response:
        parts = request.url.path.split("/")
        what = parts[4]
        if what == "branches":
            return httpx.Response(200, json=[{"name": "main"}])
        if what == "pulls":
            return httpx.Response(200, json=prs)
        if what == "commits" and len(parts) == 5:
            page = int(request.url.params.get("page", "1"))
            per_page = int(request.url.params.get("per_page", "100"))
            commit_pages.append(page)
            start = (page - 1) * per_page
            chunk = commits[start : start + per_page]
            headers = {}
            if start + per_page < len(commits):
                headers["Link"] = f'<https://api.github.com/repos/o/main/commits?per_page={per_page}&page={page + 1}>; rel="next"'
            return httpx.Response(200, json=chunk, headers=headers)
        raise AssertionError(f"unexpected request {request.url}")

    forge = GitHub(transport=httpx.MockTransport(handle))
    facts = read_facts(load_store(store.root), {"main": "o/main"}, None, forge)
    assert facts.delivered == {"ops/only-one"}
    assert commit_pages == [1]


def test_forgejo_batch_commit_fetch_avoids_n_plus_1_and_caches_shas(store):
    store.plan([("estate", [])])
    store.change(
        "estate",
        breakdown(
            deliverable("delivered-commit", repository="estate"),
            deliverable("still-open", repository="estate"),
            repository="estate",
        ),
    )

    total_prs = 120
    prs = [
        pr(i, f"feat/f-{i}", True, merge_commit_sha=f"fj{i:04d}", forgejo=True)
        for i in range(1, total_prs + 1)
    ]
    commits = [
        {
            "sha": f"fj{i:04d}",
            "commit": {"message": "Story: estate/delivered-commit" if i == 95 else f"chore {i}"},
        }
        for i in range(1, total_prs + 1)
    ]
    list_calls: list[int] = []
    single_calls: list[str] = []

    def handle(request: httpx.Request) -> httpx.Response:
        parts = request.url.path.split("/")
        what = parts[6]
        page = int(request.url.params.get("page", "1"))
        limit = int(request.url.params.get("limit", "50"))
        start = (page - 1) * limit
        if what == "branches":
            return httpx.Response(200, json=[{"name": "main"}] if page == 1 else [])
        if what == "pulls":
            return httpx.Response(200, json=prs[start : start + limit])
        if what == "commits":
            list_calls.append(page)
            return httpx.Response(200, json=commits[start : start + limit])
        if what == "git" and len(parts) >= 9 and parts[7] == "commits":
            single_calls.append(parts[8])
            return httpx.Response(200, json={"sha": parts[8], "commit": {"message": ""}})
        return httpx.Response(404)

    fj = Forgejo(api_url="https://forgejo.example", token="tok", transport=httpx.MockTransport(handle))
    loaded = load_store(store.root)

    facts1 = read_facts(loaded, {"estate": "ortusnova/homelab-estate"}, None, fj)
    assert facts1.delivered == {"estate/delivered-commit"}
    assert single_calls == []
    assert list_calls == [1, 2, 3]

    list_calls.clear()
    facts2 = read_facts(loaded, {"estate": "ortusnova/homelab-estate"}, None, fj)
    assert facts2 == facts1
    assert list_calls == []
    assert single_calls == []


def test_custom_forge_with_only_commit_message_remains_supported(store):
    store.plan([("ops", [])])
    store.change("ops", breakdown(deliverable("a", repository="main"), repository="main"))

    seen: list[tuple[str, str]] = []

    class CustomForge:
        def branches(self, repo: str) -> set[str]:
            return {"main"}

        def pulls(self, repo: str) -> list[dict]:
            return [pr(1, "feat/a", True, merge_commit_sha="abc123")]

        def commit_message(self, repo: str, sha: str) -> str:
            seen.append((repo, sha))
            return "Ship a\n\nStory: ops/a\n"

    facts = read_facts(load_store(store.root), {"main": "o/main"}, None, CustomForge())
    assert facts.delivered == {"ops/a"}
    assert seen == [("o/main", "abc123")]


def test_shared_commit_cache_persists_across_production_forge_instances():
    from planlib.forge import _SHARED_COMMIT_CACHE

    api_url = "https://api.github.invalid-cache-test.example"
    gh1 = GitHub(api_url=api_url)
    gh1._remember_commit("o/main", "deadbeef99", "feat: cached\n\nStory: ops/a\n")

    gh2 = GitHub(api_url=api_url)
    assert gh2.commit_message("o/main", "deadbeef99") == "feat: cached\n\nStory: ops/a\n"
    _SHARED_COMMIT_CACHE.clear()


def test_forge_rate_limit_error_parses_headers_and_distinguishes_permission_403():
    from planlib.forge import ForgeRateLimitError

    # 1. GitHub primary rate limit (403 + X-RateLimit-Remaining: 0 + X-RateLimit-Reset)
    gh_primary = GitHub(
        transport=httpx.MockTransport(
            lambda _req: httpx.Response(
                403,
                headers={"X-RateLimit-Remaining": "0", "X-RateLimit-Reset": "1800000900"},
                json={"message": "API rate limit exceeded"},
            )
        )
    )
    with pytest.raises(ForgeRateLimitError) as exc_primary:
        gh_primary.pulls("o/main")
    assert exc_primary.value.status_code == 403
    assert exc_primary.value.reset_at == 1800000900.0
    assert exc_primary.value.retry_after is None
    assert "rate limited" in str(exc_primary.value)

    # 2. Secondary / 429 rate limit with numeric Retry-After
    gh_429 = GitHub(
        transport=httpx.MockTransport(
            lambda _req: httpx.Response(
                429,
                headers={"Retry-After": "120"},
                json={"message": "You have exceeded a secondary rate limit"},
            )
        )
    )
    with pytest.raises(ForgeRateLimitError) as exc_429:
        gh_429.commit_messages("o/main", ["abc"])
    assert exc_429.value.status_code == 429
    assert exc_429.value.retry_after == 120.0
    assert "retry after 120s" in str(exc_429.value)

    # 3. Genuine permission 403 (remaining > 0, no Retry-After, no rate-limit body) -> plain ForgeError
    gh_perm = GitHub(
        transport=httpx.MockTransport(
            lambda _req: httpx.Response(
                403,
                headers={"X-RateLimit-Remaining": "4990", "X-RateLimit-Reset": "1800000900"},
                json={"message": "Resource not accessible by integration"},
            )
        )
    )
    with pytest.raises(ForgeError) as exc_perm:
        gh_perm.pulls("o/main")
    assert not isinstance(exc_perm.value, ForgeRateLimitError)


def test_resolve_commit_messages_partial_out_and_single_sha_cap():
    from planlib.forge import resolve_commit_messages

    # Single missing SHA not on default branch should scan at most 1 page before falling back
    # (never 20 pages of default-branch history for 1 SHA).
    list_pages: list[int] = []
    single_fetches: list[str] = []

    def handle_single_cap(request: httpx.Request) -> httpx.Response:
        parts = request.url.path.split("/")
        if parts[4] == "commits" and len(parts) == 5:
            page = int(request.url.params.get("page", "1"))
            list_pages.append(page)
            return httpx.Response(
                200,
                json=[{"sha": f"other-{page}-{i}", "commit": {"message": "other"}} for i in range(5)],
                headers={"Link": f'<https://api.github.com/repos/o/main/commits?page={page + 1}>; rel="next"'},
            )
        if parts[4] == "commits" and len(parts) == 6:
            single_fetches.append(parts[5])
            return httpx.Response(200, json={"sha": parts[5], "commit": {"message": "Story: ops/branch-pr"}})
        return httpx.Response(404)

    gh = GitHub(transport=httpx.MockTransport(handle_single_cap))
    msgs = resolve_commit_messages(gh, "o/main", ["release-sha-1"])
    assert msgs == {"release-sha-1": "Story: ops/branch-pr"}
    assert list_pages == [1]
    assert single_fetches == ["release-sha-1"]

    # partial_out preserves already-resolved commits when a later fallback fetch raises ForgeError.
    def handle_partial(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/repos/o/main/commits/sha-ok":
            return httpx.Response(200, json={"sha": "sha-ok", "commit": {"message": "ok msg"}})
        if request.url.path == "/repos/o/main/commits/sha-boom":
            return httpx.Response(503, json={"message": "unavailable"})
        return httpx.Response(404)

    gh_partial = GitHub(transport=httpx.MockTransport(handle_partial))
    partial: dict[str, str] = {}
    with pytest.raises(ForgeError, match="503"):
        resolve_commit_messages(gh_partial, "o/main", ["sha-ok", "sha-boom"], partial_out=partial)
    assert partial == {"sha-ok": "ok msg"}



