"""Tests for `planlib next` backlog projection and strict v3 `planlib graph`
compatibility with Sortie (`ortusnova/sortie/internal/plan/graph.go`
`DisallowUnknownFields()`)."""

from __future__ import annotations

import json
import yaml

from planlib import Schemas
from planlib.cli import main
from planlib.state import Facts
from tests.conftest import breakdown, deliverable, milestone
from tests.planlib.test_forge import fake as fake_github, pr

# Exact field sets accepted by ortusnova/sortie/internal/plan/graph.go with
# json.NewDecoder(...).DisallowUnknownFields() for schema_version: 3.
SORTIE_V3_TOP_FIELDS = {
    "schema_version",
    "source_digest",
    "nodes",
    "parents",
    "blocks",
    "unplanned_changes",
}
SORTIE_V3_NODE_FIELDS = {
    "plan_key",
    "kind",
    "change",
    "title",
    "body",
    "approval",
    "has_spec",
    "depth",
    "deliverable_kind",
    "covers",
    "acceptance_criteria",
    "release",
    "review",
    "approved_by",
    "approved_at",
    "repository",
    "state",
    "state_reason",
    "lineage",
    "decisions",
}
SORTIE_V3_PARENT_FIELDS = {"child", "parent"}
SORTIE_V3_BLOCK_FIELDS = {"blocker", "blocked"}
SORTIE_V3_DECISION_FIELDS = {"path", "decision", "by", "commit", "digest", "reason"}


def _assert_strict_sortie_v3(graph: dict, store_root) -> None:
    assert graph["schema_version"] == 3
    assert set(graph.keys()) <= SORTIE_V3_TOP_FIELDS
    for node in graph["nodes"]:
        assert set(node.keys()) <= SORTIE_V3_NODE_FIELDS, f"unknown node fields: {set(node.keys()) - SORTIE_V3_NODE_FIELDS}"
        for dec in node.get("decisions", []):
            assert set(dec.keys()) <= SORTIE_V3_DECISION_FIELDS
    for edge in graph["parents"]:
        assert set(edge.keys()) == SORTIE_V3_PARENT_FIELDS
    for edge in graph["blocks"]:
        assert set(edge.keys()) == SORTIE_V3_BLOCK_FIELDS
    assert Schemas.load(store_root).check("plan-graph", graph, file="g") == []


def _rich_store(store):
    """Store exercising ready stories, needs_breakdown, leading+trailing person
    tasks, milestone dependencies, unattached changes, archive exclusion,
    homelab-estate repository, and goals.yaml drift."""
    store.plan([
        ("estate-net", []),
        ("unbroken", []),
        ("after-unbroken", ["unbroken"]),
        ("later-ops", ["estate-net"]),
        ("planned-orphan", []),
    ])
    store.change(
        "estate-net",
        breakdown(
            deliverable("dns", repository="homelab-estate"),
            deliverable("ingress", ["dns"], repository="homelab-estate"),
            repository="homelab-estate",
        ),
    )
    store.tasks(
        "estate-net",
        "- [x] 1.1 Done agent item\n"
        "- [ ] 1.2 [operator] Enroll YubiKey\n"
        "- [ ] [metal] 1.3 Configure switch VLAN\n"
        "- [ ] 1.4 Verify rack cabling [metal]\n"
        "- [ ] 1.5 Approve firewall policy [operator]\n",
    )

    # needs_breakdown: missing breakdown.yaml + unchecked tasks.md
    store.change("unbroken")
    store.tasks("unbroken", "- [ ] 1.1 Write breakdown and code\n")

    # Story blocked by upstream needs_breakdown change in plan.yaml
    store.change("after-unbroken", breakdown(deliverable("wire", repository="homelab-estate")))

    # Change in m2 (depends on m1): its person tasks are blocked until m1 is done
    store.change("later-ops", breakdown(deliverable("cutover", repository="homelab-estate")))
    store.tasks("later-ops", "- [ ] 2.1 [operator] Flip prod DNS\n- [ ] 2.2 Rack metal node [metal]\n")

    # Planned change not referenced by any milestone (empty breakdown deliverables + unchecked task)
    store.change("planned-orphan", breakdown())
    store.tasks("planned-orphan", "- [ ] 1.1 Break down orphan\n")

    # Unplanned active change (also unattached)
    store.change("unplanned-scratch")

    # Archived change must be ignored by needs_breakdown, unattached, and goals drift
    archived = store.root / "openspec" / "changes" / "archive" / "2026-12-01-retired"
    archived.mkdir(parents=True)
    (archived / "tasks.md").write_text("- [ ] 1.1 Archived task\n")

    store.milestones([
        milestone("m1", [{"change": "estate-net"}, {"change": "unbroken"}]),
        milestone("m2", [{"change": "later-ops"}, {"change": "after-unbroken"}], depends_on=["m1"], goal=True),
    ])

    (store.root / "goals.yaml").write_text(
        yaml.safe_dump(
            {
                "schema_version": 1,
                "node": "ortus-nova",
                "goals": [
                    {
                        "id": "g-estate",
                        "priority": 1,
                        "status": "active",
                        "default_work_class": "feature",
                        "outcome": "Ship estate networking",
                        "linked_changes": ["estate-net", "vanished-change"],
                    },
                    {
                        "id": "g-old",
                        "priority": 2,
                        "status": "done",
                        "default_work_class": "bugfix",
                        "outcome": "Already finished",
                        "linked_changes": ["planned-orphan", "already-archived-change"],
                    },
                ],
            },
            sort_keys=False,
        )
    )
    return store


def test_default_planlib_graph_stays_strictly_v3_compatible_for_sortie(store, capsys):
    _rich_store(store)
    assert main(["graph", "--store", str(store.root)]) == 0
    raw = capsys.readouterr().out
    graph = json.loads(raw)
    _assert_strict_sortie_v3(graph, store.root)
    # None of the backlog-only keys may leak into default `planlib graph` stdout.
    for forbidden in ("ready", "needs_breakdown", "operator_tasks", "metal_tasks",
                      "unattached_changes", "goals_drift", "milestones"):
        assert forbidden not in graph


def test_planlib_next_json_emits_full_backlog_projection(store, capsys):
    _rich_store(store)
    assert main(["next", "--store", str(store.root), "--json"]) == 0
    doc = json.loads(capsys.readouterr().out)

    assert doc["offline"] is True
    assert doc["goal"] == "m2"
    assert doc["next_milestone"] == "m1"

    # Only estate-net/dns is unblocked:
    # - estate-net/ingress waits on estate-net/dns
    # - after-unbroken/wire waits on unbroken (needs_breakdown in plan.yaml)
    # - later-ops/cutover waits on estate-net (plan.yaml)
    assert [s["plan_key"] for s in doc["ready"]] == ["estate-net/dns"]
    assert doc["ready"][0]["repository"] == "homelab-estate"
    assert doc["ready"][0]["milestones"] == ["m1"]

    # needs_breakdown includes both missing breakdown.yaml and empty deliverables: []
    assert [nb["change"] for nb in doc["needs_breakdown"]] == ["planned-orphan", "unbroken"]
    by_nb = {nb["change"]: nb for nb in doc["needs_breakdown"]}
    assert by_nb["unbroken"]["has_breakdown"] is False
    assert by_nb["unbroken"]["milestones"] == ["m1"]
    assert by_nb["planned-orphan"]["has_breakdown"] is True
    assert by_nb["planned-orphan"]["milestones"] == []

    # Unblocked operator and metal tasks (both leading and trailing tags parsed cleanly;
    # later-ops tasks are blocked by estate-net & m1).
    assert [(t["id"], t["text"]) for t in doc["operator_tasks"]] == [
        ("estate-net#1.2", "Enroll YubiKey"),
        ("estate-net#1.5", "Approve firewall policy"),
    ]
    assert [(t["id"], t["text"]) for t in doc["metal_tasks"]] == [
        ("estate-net#1.3", "Configure switch VLAN"),
        ("estate-net#1.4", "Verify rack cabling"),
    ]

    # Unattached active changes (excluding archive/)
    assert [u["change"] for u in doc["unattached_changes"]] == ["planned-orphan", "unplanned-scratch"]
    assert all(u["milestones"] == [] for u in doc["unattached_changes"])

    # Milestone m1 includes unbroken -> needs_breakdown counted incomplete
    m1 = next(m for m in doc["milestones"] if m["id"] == "m1")
    assert m1["done"] is False
    assert m1["needs_breakdown"] == ["unbroken"]
    assert m1["progress"]["stories"] == {"done": 0, "total": 3}

    # goals.yaml <-> changes drift
    drift = doc["goals_drift"]
    assert drift["present"] is True
    assert drift["path"] == "goals.yaml"
    assert drift["has_drift"] is True
    assert drift["missing_linked_changes"] == [{"goal": "g-estate", "status": "active", "change": "vanished-change"}]
    assert drift["done_goal_active_changes"] == [{"goal": "g-old", "status": "done", "change": "planned-orphan"}]
    assert drift["unlinked_changes"] == ["after-unbroken", "later-ops", "unbroken", "unplanned-scratch"]


def test_planlib_next_human_output_renders_all_sections(store, capsys):
    _rich_store(store)
    assert main(["next", "--store", str(store.root)]) == 0
    out = capsys.readouterr().out
    assert "Milestones:" in out
    assert "Ready stories (1):" in out
    assert "estate-net/dns" in out
    assert "Needs breakdown (2):" in out
    assert "Operator tasks (2):" in out
    assert "Metal tasks (2):" in out
    assert "Unattached changes (2):" in out
    assert "Goals drift (goals.yaml): drift detected" in out


def test_planlib_next_and_graph_support_homelab_estate_repository_mapping(store, monkeypatch, capsys):
    store.plan([("estate-net", [])])
    store.change(
        "estate-net",
        breakdown(
            deliverable("dns", repository="homelab-estate"),
            deliverable("ingress", ["dns"], repository="homelab-estate"),
            repository="homelab-estate",
        ),
    )
    forge = fake_github(
        {"ortusnova/homelab-estate": ["main"]},
        {
            "ortusnova/homelab-estate": [
                pr(7, "feat/dns-cutover", True, body="Done.\n\nStory: estate-net/dns\n"),
            ]
        },
    )
    seen: list[dict[str, str]] = []
    from planlib import forge as forge_mod

    real_read_facts = forge_mod.read_facts

    def _patched_read_facts(st, repositories, default, f=None):
        seen.append(dict(repositories))
        return real_read_facts(st, repositories, default, forge)

    monkeypatch.setattr("planlib.cli.read_facts", _patched_read_facts)

    # 1. `planlib next --repository homelab-estate=ortusnova/homelab-estate --json`
    # sees estate-net/dns delivered via Story trailer -> estate-net/ingress is now ready!
    assert main([
        "next",
        "--store", str(store.root),
        "--repository", "homelab-estate=ortusnova/homelab-estate",
        "--json",
    ]) == 0
    doc = json.loads(capsys.readouterr().out)
    assert seen == [{"homelab-estate": "ortusnova/homelab-estate"}]
    assert doc["offline"] is False
    assert [s["plan_key"] for s in doc["ready"]] == ["estate-net/ingress"]

    # 2. `--offline` suppresses forge reads even when `--repository` is passed.
    assert main([
        "next",
        "--store", str(store.root),
        "--repository", "homelab-estate=ortusnova/homelab-estate",
        "--offline",
        "--json",
    ]) == 0
    offline_doc = json.loads(capsys.readouterr().out)
    assert len(seen) == 1  # read_facts was not called again
    assert offline_doc["offline"] is True
    assert [s["plan_key"] for s in offline_doc["ready"]] == ["estate-net/dns"]

    # 3. `planlib graph --repository homelab-estate=ortusnova/homelab-estate` stays strictly v3.
    assert main([
        "graph",
        "--store", str(store.root),
        "--repository", "homelab-estate=ortusnova/homelab-estate",
    ]) == 0
    g = json.loads(capsys.readouterr().out)
    _assert_strict_sortie_v3(g, store.root)
    nodes = {n["plan_key"]: n for n in g["nodes"]}
    assert nodes["estate-net/dns"]["repository"] == "homelab-estate"


def test_planlib_next_without_goals_yaml_reports_clean_absent_drift(store, capsys):
    store.plan([("billing", [])])
    store.change("billing", breakdown(deliverable("invoice")))
    assert main(["next", "--store", str(store.root), "--json"]) == 0
    doc = json.loads(capsys.readouterr().out)
    assert doc["goals_drift"] == {
        "present": False,
        "path": None,
        "has_drift": False,
        "missing_linked_changes": [],
        "done_goal_active_changes": [],
        "unlinked_changes": [],
    }


def test_planlib_next_supports_openspec_goals_yaml_fallback(store, capsys):
    store.plan([("billing", [])])
    store.change("billing", breakdown(deliverable("invoice")))
    (store.root / "openspec" / "goals.yaml").write_text(
        yaml.safe_dump({
            "schema_version": 1,
            "node": "homelab",
            "goals": [{"id": "g1", "status": "active", "linked_changes": ["billing"]}],
        })
    )
    assert main(["next", "--store", str(store.root), "--json"]) == 0
    doc = json.loads(capsys.readouterr().out)
    assert doc["goals_drift"]["present"] is True
    assert doc["goals_drift"]["path"] == "openspec/goals.yaml"
    assert doc["goals_drift"]["has_drift"] is False


def test_planlib_next_invalid_and_unusable_stores(store, tmp_path, capsys):
    store.plan([("billing", [])])
    store.change("billing", breakdown(deliverable("a", ["a"])))
    assert main(["next", "--store", str(store.root), "--json"]) == 1
    payload = json.loads(capsys.readouterr().out)
    assert payload["ok"] is False and payload["errors"][0]["code"] == "cycle"

    assert main(["next", "--store", str(tmp_path / "missing"), "--json"]) == 2
    assert "not found" in capsys.readouterr().err


def test_story_states_derives_delivered_without_manual_delivered_by(store):
    """End-to-end check that story_states marks a story delivered from forge Facts
    derived from a merged PR without any `delivered_by:` field in breakdown.yaml."""
    from planlib.decisions import DecisionLog
    from planlib.state import DELIVERED, story_states
    from planlib.store import load_store

    store.plan([("estate", [])])
    store.change("estate", breakdown(deliverable("dns", repository="homelab-estate"), repository="homelab-estate"))
    forge = fake_github(
        {},
        {"ortusnova/homelab-estate": [pr(5, "feat/dns", True, body="Story: estate/dns")]},
    )
    from planlib.forge import read_facts

    loaded = load_store(store.root)
    facts = read_facts(loaded, {"homelab-estate": "ortusnova/homelab-estate"}, None, forge)
    assert facts == Facts(started=frozenset(), delivered=frozenset({"estate/dns"}))
    states = story_states(loaded, DecisionLog(tip="0" * 40, checked=True), facts)
    assert states["estate/dns"].state == DELIVERED


def test_planlib_next_unblocks_later_milestone_person_tasks_once_predecessor_done(store, capsys):
    store.plan([("m1-work", []), ("m2-work", ["m1-work"])])
    store.change("m1-work", breakdown(deliverable("a", delivered_by=["o/r#1"])))
    store.change("m2-work", breakdown(deliverable("b")))
    store.tasks("m2-work", "- [ ] 1.1 [operator] Cut over prod\n- [ ] 1.2 Rack server [metal]\n")
    store.milestones([
        milestone("m1", [{"change": "m1-work"}]),
        milestone("m2", [{"change": "m2-work"}], depends_on=["m1"]),
    ])
    assert main(["next", "--store", str(store.root), "--json"]) == 0
    doc = json.loads(capsys.readouterr().out)
    assert [s["plan_key"] for s in doc["ready"]] == ["m2-work/b"]
    assert [(t["id"], t["text"]) for t in doc["operator_tasks"]] == [("m2-work#1.1", "Cut over prod")]
    assert [(t["id"], t["text"]) for t in doc["metal_tasks"]] == [("m2-work#1.2", "Rack server")]


def test_signed_v3_graph_stays_strictly_sortie_compatible_with_homelab_estate_delivery(store, monkeypatch, capsys):
    """A store with decision/keys schemas emits full v3 story state fields
    (state, state_reason, lineage, decisions) from automatic forge delivery
    while remaining strictly accepted by Sortie's DisallowUnknownFields() v3 decoder."""
    import shutil
    from pathlib import Path
    from planlib import forge as forge_mod

    template_schemas = Path(__file__).resolve().parents[2] / "src" / "workbench" / "store_template" / "openspec" / "schemas" / "planning"
    dest_schemas = store.root / "openspec" / "schemas" / "planning"
    for name in ("decision.schema.json", "keys.schema.json"):
        shutil.copy(template_schemas / name, dest_schemas / name)

    store.plan([("estate-net", [])])
    store.change(
        "estate-net",
        breakdown(
            deliverable("dns", repository="homelab-estate"),
            deliverable("firewall", repository="homelab-estate"),
            deliverable("ingress", ["dns", "firewall"], repository="homelab-estate"),
            repository="homelab-estate",
        ),
    )
    forge = fake_github(
        {"ortusnova/homelab-estate": ["main"]},
        {
            "ortusnova/homelab-estate": [
                pr(10, "sortie/estate-net--dns", True),
                pr(11, "feat/fw-rules", True, body="Shipped rules.\n\nStory: estate-net/firewall\n"),
            ]
        },
    )
    real_read_facts = forge_mod.read_facts
    monkeypatch.setattr(
        "planlib.cli.read_facts",
        lambda st, repositories, default, f=None: real_read_facts(st, repositories, default, forge),
    )

    assert main([
        "graph",
        "--store", str(store.root),
        "--repository", "homelab-estate=ortusnova/homelab-estate",
    ]) == 0
    graph = json.loads(capsys.readouterr().out)
    _assert_strict_sortie_v3(graph, store.root)
    nodes = {n["plan_key"]: n for n in graph["nodes"]}
    assert nodes["estate-net/dns"]["state"] == "delivered"
    assert nodes["estate-net/firewall"]["state"] == "delivered"
    assert nodes["estate-net/ingress"]["state"] == "draft"
    assert "lineage" in nodes["estate-net/dns"] and "decisions" in nodes["estate-net/dns"]

    assert main([
        "next",
        "--store", str(store.root),
        "--repository", "homelab-estate=ortusnova/homelab-estate",
        "--json",
    ]) == 0
    doc = json.loads(capsys.readouterr().out)
    assert [s["plan_key"] for s in doc["ready"]] == ["estate-net/ingress"]
    assert doc["ready"][0]["state"] == "draft"


def test_ready_blocks_transitively_through_empty_change_and_skips_declared_done_tasks(store, capsys):
    store.plan([("done-ms", []), ("first", []), ("empty-mid", ["first"]), ("final", ["empty-mid"])])
    store.change("done-ms", breakdown(deliverable("legacy")))
    store.tasks("done-ms", "- [ ] 1.1 [operator] Old manual step\n")
    store.change("first", breakdown(deliverable("a")))
    store.change("empty-mid", breakdown())
    store.change("final", breakdown(deliverable("z")))
    store.milestones([
        milestone("m0", [{"change": "done-ms"}], done=True),
        milestone("m1", [{"change": "first"}, {"change": "empty-mid"}, {"change": "final"}], depends_on=["m0"]),
    ])
    assert main(["next", "--store", str(store.root), "--json"]) == 0
    doc = json.loads(capsys.readouterr().out)
    # final/z must remain blocked while first/a is still open across empty-mid.
    assert [s["plan_key"] for s in doc["ready"]] == ["first/a"]
    # done-ms belongs exclusively to a declared_done milestone -> its operator task is settled.
    assert doc["operator_tasks"] == []
