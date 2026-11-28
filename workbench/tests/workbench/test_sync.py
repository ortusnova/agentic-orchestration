"""The plan syncs on its own into a tracker (workbench-auto-sync), for a
store without signed decisions; a signed store is not synced."""

from __future__ import annotations

import time

from fastapi.testclient import TestClient

from workbench.app import create_app
from tests.conftest import breakdown, deliverable
from tests.workbench.conftest import P, make_config, project, settle, sign_in
from tests.workbench.fake_sortie import FakeSortie
from tests.workbench.test_watch import validate_offline, wait_for

FAST = {"sync_backoff_first": 0.05, "sync_backoff_max": 0.2}


def setup(store, fake, **cfg):
    store.plan([("billing", [])])
    store.change("billing", breakdown(deliverable("invoice", covers=["billing#Do invoice"]), deliverable("tax", ["invoice"], covers=["billing#Do tax"])))
    return create_app(make_config(store.root, **{**FAST, **cfg}), validate=validate_offline, sortie=fake.client())


def previews(fake):
    return [r for r in fake.requests if r[1] == "/api/v1/plan/sync" and not r[2].get("apply")]


def apply_requests(fake):
    return [r for r in fake.requests if r[1] == "/api/v1/plan/sync" and r[2].get("apply")]


def sync_status(app):
    return project(app).sync.status()


def synced(app, after: int = 0) -> bool:
    """Wait until a sync that started after run ``after`` has succeeded."""
    return wait_for(lambda: sync_status(app)["runs"] > after and sync_status(app)["state"] == "synced", timeout=3)


def node(graph, key):
    return next(n for n in graph["nodes"] if n["plan_key"] == key)






def test_a_stale_preview_is_retried_once(store):
    fake = FakeSortie()
    app = setup(store, fake)
    with TestClient(app) as client:
        sign_in(client)
        assert synced(app)
        runs, tries = sync_status(app)["runs"], len(apply_requests(fake))
        fake.stale_once = True
        project(app).sync.trigger("test")
        assert synced(app, runs)
        assert len(apply_requests(fake)) == tries + 2
        assert apply_requests(fake)[-1][2]["preview_id"] != apply_requests(fake)[-2][2]["preview_id"]


def test_a_missing_capability_stops_before_apply(store):
    fake = FakeSortie()
    fake.capabilities = ["create_issue", "set_parent"]
    app = setup(store, fake)
    with TestClient(app) as client:
        sign_in(client)
        assert wait_for(lambda: sync_status(app)["state"] == "failed")
        reason = sync_status(app)["reason"]
        assert reason["code"] == "tracker_unsupported_operation" and "link_dependency" in reason["message"]
        time.sleep(0.4)
        assert apply_requests(fake) == [] and len(previews(fake)) == 1


def test_an_invalid_plan_is_not_synced(store):
    fake = FakeSortie()
    app = setup(store, fake)
    store.change("billing", breakdown(deliverable("a", ["a"], covers=["billing#Do a"])))
    with TestClient(app) as client:
        sign_in(client)
        assert wait_for(lambda: sync_status(app)["state"] == "failed")
        assert sync_status(app)["reason"]["code"] == "plan_invalid"
        assert previews(fake) == []
        assert project(app).hub.doc["sync"]["reason"]["code"] == "plan_invalid"

        store.change("billing", breakdown(deliverable("a", covers=["billing#Do a"])))
        settle(client)
        assert wait_for(lambda: sync_status(app)["state"] == "synced", timeout=3)








def test_sortie_unreachable_then_back(store):
    fake = FakeSortie()
    fake.unreachable = True
    app = setup(store, fake)
    with TestClient(app) as client:
        sign_in(client)
        assert wait_for(lambda: sync_status(app)["state"] == "failed")
        status = sync_status(app)
        assert status["reason"]["code"] == "sortie_unreachable" and status["retry_at"] is not None
        fake.unreachable = False
        assert wait_for(lambda: sync_status(app)["state"] == "synced", timeout=3)


def test_status_routes_and_retry(store):
    fake = FakeSortie()
    app = setup(store, fake)
    with TestClient(app) as client:
        sign_in(client)
        assert synced(app)
        r = client.get(f"{P}/sync")
        assert r.status_code == 200 and r.json()["state"] == "synced"
        assert project(app).hub.doc["sync"]["state"] == "synced"
        runs = r.json()["runs"]
        r = client.post(f"{P}/sync/retry")
        assert r.status_code == 200
        assert synced(app, runs)
        # The confirmation routes are gone.
        assert client.post(f"{P}/sync/preview").status_code in (404, 405)
        assert client.post(f"{P}/sync/apply", json={"preview_id": "p1", "confirm": True}).status_code in (404, 405)
