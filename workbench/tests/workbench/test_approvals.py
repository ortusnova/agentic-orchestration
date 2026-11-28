from __future__ import annotations


import planlib
from fastapi.testclient import TestClient

from tests.conftest import breakdown, deliverable
from tests.workbench.conftest import P, make_config, project, settle, sign_in
from tests.workbench.fake_oidc import CLIENT_ID, CLIENT_SECRET, ISSUER, REDIRECT, FakeProvider
from tests.workbench.fake_sortie import FakeSortie
from tests.workbench.test_identity import sign_in_oidc
from tests.workbench.test_watch import validate_offline
from workbench.app import create_app
from workbench.oidc import OIDCClient

STATES = {"release": "Todo", "backlog": "Backlog", "cancel": "Canceled", "done": "Done"}


def billing(store, *extra):
    store.plan([("accounts", []), ("billing", ["accounts"])])
    store.change("accounts", breakdown(deliverable("a3", covers=["accounts#Do a3"])))
    store.change("billing", breakdown(deliverable("b1", ["accounts/a3"], covers=["billing#Do b1"]), deliverable("b2", covers=["billing#Do b2"]), *extra))


def app_for(store, fake, **cfg):
    return create_app(make_config(store.root, **cfg), validate=validate_offline, sortie=fake.client())


def status(app, key):
    return next(n for n in project(app).hub.doc["nodes"] if n["plan_key"] == key)




def test_frozen_story_edit_is_refused(store):
    billing(store)
    fake = FakeSortie()
    fake.plan_states = STATES
    fake.issue("billing/b2", state="In Progress", runtime={"status": "running"})
    app = app_for(store, fake)
    with TestClient(app) as client:
        sign_in(client)
        client.post(f"{P}/approve", json={"epic": "billing"})
        project(app).hub.frozen = {}
        settle(client)
        assert status(app, "billing/b2")["plan_status"] == "frozen"
        store.change("billing", breakdown(deliverable("b1", ["accounts/a3"], covers=["billing#Do b1"]), deliverable("b2", title="Changed", covers=["billing#Do b2"])))
        settle(client)
        assert any(e["code"] == "frozen" for e in project(app).plan.errors)










def test_unverified_claim_needs_rereview(store):
    billing(store)
    fake = FakeSortie()
    fake.plan_states = STATES
    fake.issue("billing/b2", state="Done", terminal=True, satisfaction="unverified_no_change", unverified_reason="no_mirror")
    app = app_for(store, fake)
    with TestClient(app) as client:
        sign_in(client)
        settle(client)
        assert status(app, "billing/b2")["rereview"] == {"reason": "unverified_no_change", "ref": "no_mirror"}


def test_planner_cannot_act(store, tmp_path):
    billing(store)
    provider = FakeProvider()
    provider.claims["groups"] = ["eng"]
    cfg = make_config(store.root, password_hash="", oidc_issuer=ISSUER, oidc_client_id=CLIENT_ID, oidc_client_secret=CLIENT_SECRET,
                      oidc_redirect_url=REDIRECT, oidc_planner_group="eng", oidc_approver_group="plan-approvers")
    app = create_app(cfg, validate=validate_offline, sortie=FakeSortie().client(),
                     oidc=OIDCClient(ISSUER, CLIENT_ID, CLIENT_SECRET, REDIRECT, transport=provider.transport()))
    with TestClient(app) as client:
        sign_in_oidc(client, provider)
        for path, body in [("approve", {"epic": "billing"}), ("stories/pull-back", {"key": "billing/b2"}),
                           ("stories/cancel", {"key": "billing/b2"}), ("stories/supersede", {"key": "billing/b2"})]:
            r = client.post(f"{P}/{path}", json=body)
            assert r.status_code == 403 and r.json()["error"]["code"] == "role_required", path




def with_spec(store, change, *names):
    """Give a change a delta spec, ``<change>/spec.md``, with one requirement per name."""
    d = store.change(change) / "specs" / change
    d.mkdir(parents=True, exist_ok=True)
    body = "## ADDED Requirements\n\n"
    for n in names:
        body += f"### Requirement: {n}\nIt SHALL {n}.\n\n#### Scenario: s\n- **WHEN** a\n- **THEN** b\n\n"
    (d / "spec.md").write_text(body)


def show_specs(root, change):
    """A fake `openspec show`: what with_spec wrote, as OpenSpec reports it."""
    specs = root / "openspec" / "changes" / change / "specs"
    deltas = []
    for f in sorted(specs.rglob("spec.md")):
        for line in f.read_text().splitlines():
            if line.startswith("### Requirement: "):
                name = line.removeprefix("### Requirement: ")
                deltas.append({"spec": f.parent.relative_to(specs).as_posix(), "operation": "ADDED",
                               "requirement": {"text": f"It SHALL {name}."}})
    return {"deltas": deltas}


def validate_specs(root, **kw):
    return planlib.validate(root, show=show_specs, **kw)


def not_ready(app):
    return {i["key"]: i for i in project(app).hub.home["not_ready"] if i["kind"] == "story"}









def test_the_workbench_records_no_decision(store):
    """A person's decision is a signed record in the store (spec store
    plan-decisions-in-git, design D11): even a store without the signed
    schemas gets the planlib decide command, never an approval in the
    workbench's database."""
    billing(store)
    app = app_for(store, FakeSortie())
    with TestClient(app) as client:
        sign_in(client)
        settle(client)
        for path, body, action in [("approve", {"keys": ["billing/b2"]}, "approve"), ("stories/pull-back", {"key": "billing/b2"}, "withdraw"),
                                   ("stories/cancel", {"key": "billing/b2"}, "cancel"), ("stories/supersede", {"key": "billing/b2"}, "approve")]:
            r = client.post(f"{P}/{path}", json=body)
            assert r.status_code == 409 and r.json()["error"]["code"] == "signed_decisions", path
            assert r.json()["error"]["command"].startswith(f"planlib decide {action} billing/b2"), path
        assert status(app, "billing/b2")["approval"] == "draft"
