"""The forge's facts (spec store plan-decisions-in-git, design D6, D10),
against a fake GitHub."""

from __future__ import annotations

import httpx
import pytest
import yaml

from planlib.forge import ForgeError, GitHub, identifier, plan_key_of, read_facts
from planlib.store import load_store
from tests.conftest import breakdown, deliverable


def fake(branches: dict[str, list[str]], pulls: dict[str, list[dict]], fail: bool = False) -> GitHub:
    def handle(request: httpx.Request) -> httpx.Response:
        if fail:
            raise httpx.ConnectError("down")
        parts = request.url.path.split("/")   # /repos/<owner>/<repo>/<what>
        repo, what = f"{parts[2]}/{parts[3]}", parts[4]
        if what == "branches":
            return httpx.Response(200, json=[{"name": b} for b in branches.get(repo, [])])
        return httpx.Response(200, json=pulls.get(repo, []))
    return GitHub(transport=httpx.MockTransport(handle))


def pr(number: int, branch: str, merged: bool) -> dict:
    return {"number": number, "head": {"ref": branch}, "merged_at": "2026-11-28T00:00:00Z" if merged else None}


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


def test_started_and_delivered_come_from_branches_and_pull_requests(stores):
    forge = fake({"o/main": ["main", "sortie/billing--a"]},
                 {"o/main": [pr(1, "sortie/billing--b", True)], "o/other": [pr(4, "x", True)]})
    facts = read_facts(load_store(stores.root), {"main": "o/main", "side": "o/side"}, None, forge)
    assert facts.started == {"billing/a", "billing/b"}
    assert facts.delivered == {"billing/b", "billing/c"}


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
