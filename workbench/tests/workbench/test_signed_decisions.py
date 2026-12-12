"""A store that keeps signed decisions (spec store plan-decisions-in-git):
the workbench shows the states planlib derives, offers the planlib decide
command instead of its own approval, and syncs nothing."""

from __future__ import annotations

import shutil

import pytest
from fastapi.testclient import TestClient

from tests.planlib.test_decisions import TEST_TYPES, Repo
from tests.workbench.conftest import P, make_config, project, settle, sign_in
from tests.workbench.fake_sortie import FakeSortie
from tests.workbench.test_watch import validate_offline
from workbench.app import create_app

pytestmark = pytest.mark.skipif(shutil.which("ssh-keygen") is None, reason="ssh-keygen is not installed")


def validate_signed(root, **kw):
    return validate_offline(root, key_types=TEST_TYPES, **kw)


def node(app, key):
    return next(n for n in project(app).hub.doc["nodes"] if n["plan_key"] == key)


@pytest.fixture
def signed(store, tmp_path):
    repo = Repo(store, tmp_path)
    repo.root_keys()
    repo.record("r1", "approve", "billing/b", "alice")
    repo.commit("approve b", signer="alice")
    return repo


def test_the_workbench_shows_signed_states_and_refuses_its_own_approval(signed):
    fake = FakeSortie()
    fake.plan_states = {"release": "Todo", "backlog": "Backlog", "cancel": "Canceled", "done": "Done"}
    app = create_app(make_config(signed.root, plan_root_key=signed.fp("alice")), validate=validate_signed,
                     sortie=fake.client())
    with TestClient(app) as client:
        sign_in(client)
        settle(client)
        assert project(app).plan.signed
        b = node(app, "billing/b")
        assert b["state"] == "approved" and b["plan_status"] == "ready"
        assert any(d["action"] == "withdraw" and "planlib decide withdraw billing/b" in d["command"] for d in b["decide"])
        assert node(app, "billing/a")["plan_status"] == "needs_spec"

        r = client.post(f"{P}/approve", json={"keys": ["billing/c"]})
        assert r.status_code == 409 and r.json()["error"]["code"] == "signed_decisions"
        assert "planlib decide approve billing/c" in r.json()["error"]["command"]
        for path in ("stories/pull-back", "stories/cancel", "stories/supersede"):
            r = client.post(f"{P}/{path}", json={"key": "billing/b"})
            assert r.status_code == 409 and r.json()["error"]["code"] == "signed_decisions", path

        settle(client)
        assert not [r for r in fake.requests if r[1] == "/api/v1/plan/sync"]


def test_without_the_root_key_nothing_is_approved(signed):
    fake = FakeSortie()
    app = create_app(make_config(signed.root), validate=validate_signed, sortie=fake.client())
    with TestClient(app) as client:
        sign_in(client)
        settle(client)
        assert node(app, "billing/b")["state"] == "draft"


def test_lifespan_starts_and_answers_probes_without_blocking_on_slow_forge(signed, monkeypatch):
    """Regression: a slow/stalled forge lookup in SignedFacts must never block
    FastAPI lifespan() from yielding and serving /api/auth/mode (< 1s), and must
    hydrate live forge facts asynchronously in the background once unblocked."""
    import threading
    import time

    from planlib.state import Facts
    from tests.workbench.test_watch import wait_for

    entered = threading.Event()
    release = threading.Event()

    def slow_read_facts(_loaded, _repos, _default, _forge=None):
        entered.set()
        release.wait(timeout=10.0)
        return Facts(started=frozenset({"billing/b"}), delivered=frozenset({"billing/b"}))

    monkeypatch.setattr("planlib.forge.read_facts", slow_read_facts)

    fake = FakeSortie()
    cfg = make_config(
        signed.root,
        plan_root_key=signed.fp("alice"),
        plan_repositories={"main": "ortusnova/homelab"},
        plan_default_repository="ortusnova/homelab",
        forge_poll_seconds=0,
    )
    app = create_app(cfg, validate=validate_signed, sortie=fake.client())

    started_at = time.monotonic()
    try:
        with TestClient(app) as client:
            r = client.get("/api/auth/mode")
            elapsed = time.monotonic() - started_at
            assert r.status_code == 200
            assert r.json() == {"mode": "local"}
            assert elapsed < 1.0, f"startup blocked for {elapsed:.2f}s waiting on forge"

            # Local validation already completed before yield while forge lookup is still blocked.
            assert project(app).plan.graph is not None
            assert entered.wait(timeout=2.0), "background forge hydration did not start"

            # Unblock the forge lookup and verify live facts hydrate asynchronously.
            release.set()
            assert wait_for(lambda: node(app, "billing/b")["state"] == "delivered", timeout=5.0)
    finally:
        release.set()
