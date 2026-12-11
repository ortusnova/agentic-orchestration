"""Backend tests for Design D4: CNPG deliveries, needs_breakdown milestone counters,
ranked Attention Inbox views, YubiKey draft approval handoffs, [operator]/[metal]
tasks, goals<->changes drift, and live SSE propagation.
"""

from __future__ import annotations

import json
import time

import httpx
import pytest
import yaml
from fastapi.testclient import TestClient

from tests.conftest import breakdown, deliverable, milestone
from tests.workbench.conftest import P, PASSWORD, make_config, settle, sign_in
from tests.workbench.fake_sortie import FakeSortie
from tests.workbench.live import live_server
from tests.workbench.test_approvals import STATES, app_for
from tests.workbench.test_watch import validate_offline
from workbench.app import create_app
from workbench.execution_store import ExecutionStore
from workbench.forge_sync import sign_forgejo_webhook, sign_github_webhook
from workbench.home import build_home, format_deliveries, group_attention_inbox

WEBHOOK_SECRET = "d4-home-webhook-secret"


def _signed_app(store, fake: FakeSortie, **config_kw):
    cfg = make_config(
        store.root,
        sync_enabled=False,
        forge_webhook_secret=WEBHOOK_SECRET,
        forge_poll_seconds=0,
        **config_kw,
    )
    return create_app(cfg, validate=validate_offline, sortie=fake.client())


def _seed_ten_delivered_plus_needs_breakdown(store) -> list[str]:
    """Build a milestone with 10 stories plus 1 needs_breakdown change."""
    store.plan([("shipped", []), ("upcoming-nb", [])])
    story_ids = [f"s{i:02d}" for i in range(1, 11)]
    store.change(
        "shipped",
        breakdown(*(deliverable(sid, covers=[f"shipped#Deliver {sid}"]) for sid in story_ids)),
    )
    store.change("upcoming-nb")
    store.tasks(
        "upcoming-nb",
        "- [ ] 1.1 Break down and implement worker sandboxing\n"
        "- [ ] 1.2 Wire telemetry [operator]\n",
    )
    store.milestones([
        milestone(
            "m1",
            [{"change": "shipped"}, {"change": "upcoming-nb"}],
            goal=True,
            title="M1: ten-plus-nb",
        ),
    ])
    return [f"shipped/{sid}" for sid in story_ids]


# ---------------------------------------------------------------------------
# 1. Milestone needs_breakdown accuracy (regression against false 10/10)
# ---------------------------------------------------------------------------


def test_milestone_with_10_delivered_stories_and_needs_breakdown_is_never_done_or_10_of_10(store):
    """Scenario: Milestone table reflects needs_breakdown alongside delivered stories."""
    keys = _seed_ten_delivered_plus_needs_breakdown(store)
    fake = FakeSortie()
    fake.plan_states = STATES
    app = _signed_app(store, fake)

    with TestClient(app) as client:
        sign_in(client)
        settle(client)
        es: ExecutionStore = app.state.execution_store
        for idx, pk in enumerate(keys, start=1):
            es.record_delivery(
                project="store",
                plan_key=pk,
                repository="ortusnova/homelab",
                pr_number=100 + idx,
                pr_url=f"https://github.com/ortusnova/homelab/pull/{100 + idx}",
                pr_title=f"Deliver {pk}",
                head_branch=f"sortie/{pk.replace('/', '--')}",
                merge_commit_sha=f"{idx:040x}",
                attribution="branch",
                source="webhook",
                merged_at="2026-12-11T08:00:00Z",
            )
        app.state.projects.rebuild_hubs()

        home = client.get(f"{P}/home").json()
        m1 = home["milestones"][0]
        assert m1["id"] == "m1"
        assert m1["done"] is False
        assert m1["needs_breakdown"] == ["upcoming-nb"]
        assert m1["needs_breakdown_count"] == 1
        assert m1["progress"]["needs_breakdown"] == {"done": 0, "total": 1}
        # Regression check: must be 10/11, NEVER 10/10!
        assert m1["progress"]["stories"] == {"done": 10, "total": 11}
        assert home["next"] == "m1"
        assert home["health"]["verdict"] != "done"
        assert home["timeline"]["here"] < 1.0
        assert home["timeline"]["to_goal"] < 1.0
        # Change appears both in not_ready and in Attention Inbox needs_breakdown group.
        assert any(i["key"] == "upcoming-nb" and i["reason"] == "no_breakdown" for i in home["not_ready"])
        nb_group = next(g for g in home["attention_inbox"]["groups"] if g["id"] == "needs_breakdown")
        assert nb_group["count"] == 1
        assert nb_group["items"][0]["metadata"]["change"] == "upcoming-nb"
        assert nb_group["items"][0]["metadata"]["unchecked_tasks"] == 2


# ---------------------------------------------------------------------------
# 2. CNPG delivery attribution (GitHub + Forgejo, branch + trailer, offline)
# ---------------------------------------------------------------------------


def test_cnpg_deliveries_surface_pr_and_commit_attribution_across_forges(store):
    store.plan([("alpha", [])])
    store.change(
        "alpha",
        breakdown(
            deliverable("s1", covers=["alpha#First"]),
            deliverable("s2", ["s1"], covers=["alpha#Second"]),
        ),
    )
    store.milestones([milestone("m1", [{"change": "alpha"}], goal=True, title="M1: alpha")])

    fake = FakeSortie()
    fake.plan_states = STATES
    app = _signed_app(store, fake)

    with TestClient(app) as client:
        sign_in(client)
        settle(client)

        # 1. GitHub merge webhook attributed via branch name
        gh_payload = json.dumps({
            "action": "closed",
            "repository": {"full_name": "ortusnova/homelab"},
            "pull_request": {
                "number": 42,
                "merged": True,
                "title": "feat(alpha): implement s1",
                "html_url": "https://github.com/ortusnova/homelab/pull/42",
                "merge_commit_sha": "abcdef1234567890abcdef1234567890abcdef12",
                "merged_at": "2026-12-11T08:15:00Z",
                "head": {"ref": "sortie/alpha--s1"},
                "body": "",
            },
        }).encode()
        r1 = client.post(
            "/api/v1/webhooks/github",
            content=gh_payload,
            headers={
                "X-GitHub-Event": "pull_request",
                "X-GitHub-Delivery": "gh-deliv-42",
                "X-Hub-Signature-256": sign_github_webhook(WEBHOOK_SECRET, gh_payload),
            },
        )
        assert r1.status_code == 202

        # 2. Forgejo merge webhook attributed via Story trailer
        fj_payload = json.dumps({
            "action": "closed",
            "repository": {"full_name": "ortusnova/homelab"},
            "pull_request": {
                "number": 43,
                "merged": True,
                "title": "feat(alpha): implement s2",
                "html_url": "https://forge.ortusnova.local/ortusnova/homelab/pulls/43",
                "merge_commit_sha": "1234567890abcdef1234567890abcdef12345678",
                "merged_at": "2026-12-11T08:20:00Z",
                "head": {"ref": "feat/custom-branch"},
                "body": "Implements second story.\n\nStory: alpha/s2\n",
            },
        }).encode()
        r2 = client.post(
            "/api/v1/webhooks/forgejo",
            content=fj_payload,
            headers={
                "X-Forgejo-Event": "pull_request",
                "X-Forgejo-Delivery": "fj-deliv-43",
                "X-Forgejo-Signature": sign_forgejo_webhook(WEBHOOK_SECRET, fj_payload),
            },
        )
        assert r2.status_code == 202

        home = client.get(f"{P}/home").json()
        deliveries = {d["plan_key"]: d for d in home["deliveries"]}
        assert set(deliveries) == {"alpha/s1", "alpha/s2"}

        d1 = deliveries["alpha/s1"]
        assert d1["pr_ref"] == "ortusnova/homelab#42"
        assert d1["pr_url"] == "https://github.com/ortusnova/homelab/pull/42"
        assert d1["merge_commit_sha"] == "abcdef1234567890abcdef1234567890abcdef12"
        assert d1["commit_short"] == "abcdef1"
        assert d1["commit_url"] == "https://github.com/ortusnova/homelab/commit/abcdef1234567890abcdef1234567890abcdef12"
        assert d1["attribution"] == "branch"
        assert d1["source"] == "webhook"
        assert d1["forge_kind"] == "github"

        d2 = deliveries["alpha/s2"]
        assert d2["pr_ref"] == "ortusnova/homelab#43"
        assert d2["commit_short"] == "1234567"
        assert d2["commit_url"] == "https://forge.ortusnova.local/ortusnova/homelab/commit/1234567890abcdef1234567890abcdef12345678"
        assert d2["attribution"] == "trailer"
        assert d2["forge_kind"] == "forgejo"

        # Milestone stories count both CNPG-delivered stories and graph nodes carry delivery overlay.
        assert home["milestones"][0]["progress"]["stories"] == {"done": 2, "total": 2}
        assert home["milestones"][0]["done"] is True
        graph = client.get(f"{P}/graph").json()
        by_key = {n["plan_key"]: n for n in graph["nodes"]}
        assert by_key["alpha/s1"]["plan_status"] == "delivered"
        assert by_key["alpha/s1"]["delivery"]["pulls"][0]["merge_commit_url"] == d1["commit_url"]


def test_cnpg_deliveries_keep_story_progress_visible_when_sortie_unreachable(store):
    store.plan([("alpha", [])])
    store.change("alpha", breakdown(deliverable("s1", covers=["alpha#First"]), deliverable("s2", covers=["alpha#Second"])))
    store.milestones([milestone("m1", [{"change": "alpha"}], goal=True)])
    fake = FakeSortie()
    fake.unreachable = True
    app = _signed_app(store, fake)

    with TestClient(app) as client:
        sign_in(client)
        settle(client)
        app.state.execution_store.record_delivery(
            project="store",
            plan_key="alpha/s1",
            repository="ortusnova/homelab",
            pr_number=7,
            pr_url="https://github.com/ortusnova/homelab/pull/7",
            merge_commit_sha="deadbeef" * 5,
            attribution="branch",
            source="poll",
        )
        app.state.projects.rebuild_hubs()
        home = client.get(f"{P}/home").json()
        assert home["story_progress"] == "last_known"
        assert home["milestones"][0]["progress"]["stories"] == {"done": 1, "total": 2}
        assert len(home["deliveries"]) == 1


# ---------------------------------------------------------------------------
# 3. Draft batches (YubiKey handoff), [operator]/[metal] tasks, goals drift,
#    and ranked 5-group Attention Inbox across Home & /api/v1/inbox
# ---------------------------------------------------------------------------


def _seed_full_attention_store(store) -> None:
    store.plan([
        ("alpha", []),
        ("gamma-nb", []),
    ])
    store.change(
        "alpha",
        breakdown(
            deliverable("s1", covers=["alpha#Deliver s1"]),
            deliverable("s2", covers=["alpha#Deliver s2"]),
        ),
    )
    store.tasks(
        "alpha",
        "- [ ] 1.1 [operator] Rotate staging TLS certificate\n"
        "- [ ] 1.2 [metal] Provision NVMe scratch volume on worker-01\n",
    )
    store.change("gamma-nb")
    store.tasks("gamma-nb", "- [ ] 1.1 Author breakdown for gamma-nb\n")
    store.milestones([
        milestone("m1", [{"change": "alpha"}, {"change": "gamma-nb"}], goal=True, title="M1: full-inbox"),
    ])
    (store.root / "goals.yaml").write_text(
        yaml.safe_dump({
            "goals": [
                {"id": "g-active", "status": "active", "linked_changes": ["alpha", "missing-change"]},
                {"id": "g-done", "status": "done", "linked_changes": ["gamma-nb"]},
            ],
        }),
        encoding="utf-8",
    )


def test_attention_inbox_surfaces_all_five_ranked_groups_and_preserves_signed_git_handoff(store):
    """Scenario: Attention UI displays draft approval batches, person tasks, and goals drift."""
    _seed_full_attention_store(store)
    fake = FakeSortie()
    fake.plan_states = STATES
    app = _signed_app(store, fake)

    with TestClient(app) as client:
        sign_in(client)
        settle(client)

        # Create a runtime incident + HITL gate via /api/v1/inbox.
        inc = client.post(
            "/api/v1/inbox",
            json={
                "kind": "incident_brief",
                "title": "CNPG replica lag above threshold",
                "summary": "ops-triage detected 12s replication lag",
                "source": "ops-triage",
                "severity": "critical",
                "decision_mode": "runtime_hitl",
                "gate_id": "gate-inc-1",
                "project": "store",
                "environment": "prod",
            },
        )
        assert inc.status_code == 201

        gate = client.post(
            "/api/v1/inbox",
            json={
                "kind": "release_promotion",
                "title": "Promote workbench v0.9.2 to prod",
                "summary": "OpenObserve soak passed 0 errors",
                "source": "release-steward",
                "severity": "high",
                "decision_mode": "runtime_hitl",
                "gate_id": "gate-rel-2",
                "project": "store",
                "url": "https://github.com/ortusnova/homelab-estate/pull/99",
            },
        )
        assert gate.status_code == 201

        # 1. Verify Home API payload
        home = client.get(f"{P}/home").json()
        inbox = home["attention_inbox"]
        group_ids = [g["id"] for g in inbox["groups"]]
        assert group_ids == ["runtime", "approve", "needs_breakdown", "operator_metal", "goals_drift"]
        by_group = {g["id"]: g for g in inbox["groups"]}

        # Runtime HITL & incidents ranked first (critical incident rank 1)
        assert by_group["runtime"]["count"] == 2
        assert by_group["runtime"]["items"][0]["kind"] == "incident_brief"
        assert by_group["runtime"]["items"][0]["rank"] == 1
        assert by_group["runtime"]["items"][1]["kind"] == "release_promotion"

        # Approve group: unblocked draft batch with YubiKey handoff commands
        assert by_group["approve"]["count"] == 1
        batch = by_group["approve"]["items"][0]
        assert batch["kind"] == "draft_approval_batch"
        assert batch["decision_mode"] == "signed_git"
        assert "planlib decide approve alpha/s1 alpha/s2 --by <you>" == batch["decision_command"]
        assert batch["metadata"]["approve_stories_command"] == "approve-stories alpha"
        assert batch["metadata"]["stories"] == ["alpha/s1", "alpha/s2"]

        # Postgres guard: attempting runtime gate resolution on signed_git batch MUST be refused.
        refused = client.post(
            f"/api/ao/gates/{batch['gate_id']}/decision",
            json={"decision": "approve", "reason": "attempt bypass"},
        )
        assert refused.status_code == 409

        # Needs breakdown group
        assert by_group["needs_breakdown"]["count"] == 1
        assert by_group["needs_breakdown"]["items"][0]["metadata"]["change"] == "gamma-nb"

        # Operator / Metal tasks group: BOTH [operator] and [metal] surfaced
        op_metal_kinds = {i["kind"] for i in by_group["operator_metal"]["items"]}
        assert op_metal_kinds == {"operator_task", "metal_task"}
        # Also surfaced in not_ready with explicit reasons
        not_ready_reasons = {i["key"]: i["reason"] for i in home["not_ready"]}
        assert not_ready_reasons["alpha#1.1"] == "operator_task"
        assert not_ready_reasons["alpha#1.2"] == "metal_task"
        assert home["needs_person"]["metal"] == 1

        # Goals drift group + top-level goals_drift summary
        assert by_group["goals_drift"]["count"] == 1
        assert home["goals_drift"]["has_drift"] is True
        assert home["goals_drift"]["missing_linked_changes"] == [
            {"goal": "g-active", "status": "active", "change": "missing-change"}
        ]
        assert home["goals_drift"]["done_goal_active_changes"] == [
            {"goal": "g-done", "status": "done", "change": "gamma-nb"}
        ]

        # 2. Verify /api/v1/inbox returns matching groups and counts
        v1 = client.get("/api/v1/inbox", params={"project": "store"}).json()
        assert [g["id"] for g in v1["groups"]] == group_ids
        assert v1["counts"]["by_group"] == inbox["counts"]["by_group"]
        assert v1["counts"]["total"] == inbox["counts"]["total"]


def test_signed_store_not_ready_draft_batch_uses_handoff_action(store):
    """In a signed store, not_ready emits read-only YubiKey handoff actions, never direct approve."""
    store.plan([("alpha", [])])
    store.change(
        "alpha",
        breakdown(
            deliverable("s1", covers=["alpha#S1"]),
            deliverable("s2", covers=["alpha#S2"]),
        ),
    )
    store.milestones([milestone("m1", [{"change": "alpha"}], goal=True)])

    r = validate_offline(store.root)
    assert r.errors == []
    nodes = [{**n, "status": "draft", "tracker": None, "runtime": None} for n in r.graph["nodes"]]
    fields = {
        "alpha/s1": {"plan_status": "draft", "held_by": [], "decide": [{"action": "approve", "command": "planlib decide approve alpha/s1 --by <you>"}]},
        "alpha/s2": {"plan_status": "draft", "held_by": [], "decide": [{"action": "approve", "command": "planlib decide approve alpha/s2 --by <you>"}]},
    }
    home = build_home(
        graph=r.graph,
        nodes=nodes,
        fields=fields,
        planning={"milestones": r.milestones, "declared": r.milestones_declared, "tasks": r.tasks},
        plan_states=STATES,
        tracker_known=False,
        valid=True,
        errors=0,
        health_inputs={
            "reachable": True,
            "sortie_error": None,
            "dispatched": True,
            "project": "T",
            "state": {"running": [], "config": {"agent": {"max_concurrent_agents": 2}}},
            "state_error": None,
            "sync": None,
        },
    )
    batch = next(i for i in home["not_ready"] if i["key"] == "alpha")
    assert batch["action"]["kind"] == "handoff"
    assert batch["decision_mode"] == "signed_git"
    assert batch["decision_command"] == "planlib decide approve alpha/s1 alpha/s2 --by <you>"
    assert batch["approve_stories_command"] == "approve-stories alpha"


# ---------------------------------------------------------------------------
# 4. Live SSE propagation for deliveries, runtime HITL gates, and resolutions
# ---------------------------------------------------------------------------


def _next_matching_sse(lines, predicate, *, timeout: float = 5.0):
    deadline = time.monotonic() + timeout
    for line in lines:
        if time.monotonic() > deadline:
            break
        if line.startswith("data: "):
            cand = json.loads(line[6:])
            if predicate(cand):
                return cand
    return None


def test_goals_drift_clears_when_goals_yaml_is_fixed(store):
    _seed_full_attention_store(store)
    fake = FakeSortie()
    fake.plan_states = STATES
    app = _signed_app(store, fake)

    with TestClient(app) as client:
        sign_in(client)
        settle(client)
        before = client.get(f"{P}/home").json()
        assert before["goals_drift"]["has_drift"] is True
        assert before["attention_inbox"]["counts"]["by_group"]["goals_drift"] == 1

        # Align goals.yaml with active changes alpha & gamma-nb.
        (store.root / "goals.yaml").write_text(
            yaml.safe_dump({
                "goals": [
                    {"id": "g-active", "status": "active", "linked_changes": ["alpha", "gamma-nb"]},
                ],
            }),
            encoding="utf-8",
        )
        settle(client)
        after = client.get(f"{P}/home").json()
        assert after["goals_drift"]["has_drift"] is False
        assert after["attention_inbox"]["counts"]["by_group"]["goals_drift"] == 0


def test_sse_streams_cnpg_deliveries_and_attention_inbox_updates_live(store):
    _seed_full_attention_store(store)
    fake = FakeSortie()
    fake.plan_states = STATES
    app = _signed_app(store, fake)

    with live_server(app) as base, httpx.Client(base_url=base, timeout=5) as client:
        assert client.post("/api/login", json={"password": PASSWORD}).status_code == 200
        with client.stream("GET", f"{P}/events") as stream:
            lines = stream.iter_lines()
            assert next(lines) == "event: graph"
            initial = json.loads(next(lines).removeprefix("data: "))
            assert initial["home"]["deliveries"] == []
            assert initial["home"]["goals_drift"]["has_drift"] is True

            # 1. Push a GitHub merge webhook -> SSE must broadcast the new delivery + updated milestone count.
            gh_payload = json.dumps({
                "action": "closed",
                "repository": {"full_name": "ortusnova/homelab"},
                "pull_request": {
                    "number": 77,
                    "merged": True,
                    "title": "Deliver alpha/s1",
                    "html_url": "https://github.com/ortusnova/homelab/pull/77",
                    "merge_commit_sha": "7777777890abcdef1234567890abcdef12345678",
                    "merged_at": "2026-12-11T08:30:00Z",
                    "head": {"ref": "sortie/alpha--s1"},
                    "body": "",
                },
            }).encode()
            with httpx.Client(base_url=base, timeout=5) as writer:
                assert writer.post("/api/login", json={"password": PASSWORD}).status_code == 200
                r = writer.post(
                    "/api/v1/webhooks/github",
                    content=gh_payload,
                    headers={
                        "X-GitHub-Event": "pull_request",
                        "X-GitHub-Delivery": "sse-deliv-77",
                        "X-Hub-Signature-256": sign_github_webhook(WEBHOOK_SECRET, gh_payload),
                    },
                )
                assert r.status_code == 202

            delivered_doc = _next_matching_sse(
                lines,
                lambda cand: any(d["plan_key"] == "alpha/s1" for d in cand["home"].get("deliveries") or []),
            )
            assert delivered_doc is not None
            assert delivered_doc["home"]["milestones"][0]["progress"]["stories"] == {"done": 1, "total": 3}
            assert delivered_doc["home"]["milestones"][0]["done"] is False

            # 2. Create a runtime HITL gate -> SSE broadcasts it in runtime group.
            with httpx.Client(base_url=base, timeout=5) as writer:
                assert writer.post("/api/login", json={"password": PASSWORD}).status_code == 200
                r = writer.post(
                    "/api/v1/inbox",
                    json={
                        "kind": "hitl_gate",
                        "title": "Approve canary cutover",
                        "source": "hatchet",
                        "severity": "critical",
                        "decision_mode": "runtime_hitl",
                        "gate_id": "sse-gate-1",
                        "project": "store",
                    },
                )
                assert r.status_code == 201

            gate_doc = _next_matching_sse(
                lines,
                lambda cand: any(
                    i["gate_id"] == "sse-gate-1"
                    for i in next(g for g in cand["home"]["attention_inbox"]["groups"] if g["id"] == "runtime")["items"]
                ),
            )
            assert gate_doc is not None

            # 3. Resolve the runtime HITL gate -> SSE clears it from pending runtime group.
            with httpx.Client(base_url=base, timeout=5) as writer:
                assert writer.post("/api/login", json={"password": PASSWORD}).status_code == 200
                r = writer.post(
                    "/api/ao/gates/sse-gate-1/decision",
                    json={"decision": "approve", "reason": "canary healthy"},
                )
                assert r.status_code == 200

            cleared_doc = _next_matching_sse(
                lines,
                lambda cand: not any(
                    i["gate_id"] == "sse-gate-1"
                    for i in next(g for g in cand["home"]["attention_inbox"]["groups"] if g["id"] == "runtime")["items"]
                ),
            )
            assert cleared_doc is not None


def test_format_deliveries_and_group_attention_inbox_unit_helpers():
    formatted = format_deliveries(
        [
            {
                "id": 1,
                "project": "p",
                "plan_key": "c/s1",
                "repository": "ortusnova/homelab",
                "pr_number": 9,
                "pr_ref": "ortusnova/homelab#9",
                "pr_url": "https://github.com/ortusnova/homelab/pull/9",
                "merge_commit_sha": "abc1234567890",
                "attribution": "trailer",
                "source": "poll",
                "forge_kind": "github",
                "recorded_at": 1700000000.0,
            }
        ],
        [{"kind": "story", "plan_key": "c/s1", "title": "Story One"}],
    )
    assert formatted[0]["story_title"] == "Story One"
    assert formatted[0]["commit_short"] == "abc1234"
    assert formatted[0]["commit_url"] == "https://github.com/ortusnova/homelab/commit/abc1234567890"

    grouped = group_attention_inbox([
        {"id": "a", "kind": "metal_task", "severity": "medium", "status": "pending", "created_at": 10},
        {"id": "b", "kind": "incident_brief", "severity": "critical", "status": "pending", "created_at": 20},
        {"id": "c", "kind": "draft_approval_batch", "severity": "high", "status": "pending", "created_at": 15},
    ])
    assert [i["id"] for i in grouped["items"]] == ["b", "c", "a"]
    assert [i["rank"] for i in grouped["items"]] == [1, 2, 3]
    assert grouped["counts"]["by_group"] == {
        "runtime": 1,
        "approve": 1,
        "needs_breakdown": 0,
        "operator_metal": 1,
        "goals_drift": 0,
    }
