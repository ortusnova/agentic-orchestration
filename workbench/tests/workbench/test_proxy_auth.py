from __future__ import annotations

import pytest
from fastapi import Depends
from fastapi.testclient import TestClient

from tests.workbench.conftest import PASSWORD, make_config, sign_in
from workbench.app import create_app
from workbench.auth import APPROVER, COOKIE_NAME, PLANNER, Sessions, local_identity, parse_proxy_groups, proxy_identity
from workbench.config import Config, ConfigError


BASE_ENV = {"WORKBENCH_SORTIE_URL": "http://sortie.test", "WORKBENCH_SECRET_KEY": "k"}


# Configuration


def test_config_explicit_proxy_mode_needs_no_password_hash():
    cfg = Config.from_env({**BASE_ENV, "WORKBENCH_AUTH_MODE": "proxy"})
    assert cfg.proxy_auth
    assert not cfg.oidc
    assert cfg.effective_auth_mode == "proxy"
    assert cfg.proxy_auth_user_header == "X-authentik-username"
    assert cfg.proxy_auth_groups_header == "X-authentik-groups"
    assert cfg.proxy_auth_email_header == "X-authentik-email"
    assert cfg.proxy_auth_approver_group == "approvers"
    assert cfg.password_hash == ""


def test_config_auto_enables_proxy_mode_when_user_header_set():
    cfg = Config.from_env({
        **BASE_ENV,
        "WORKBENCH_PROXY_AUTH_USER_HEADER": "X-authentik-username",
        "WORKBENCH_PROXY_AUTH_APPROVER_GROUP": "approvers,authentik Admins",
    })
    assert cfg.proxy_auth
    assert cfg.effective_auth_mode == "proxy"
    assert cfg.proxy_auth_user_header == "X-authentik-username"
    assert cfg.proxy_auth_approver_group == "approvers,authentik Admins"


def test_config_rejects_invalid_auth_mode_and_conflicts():
    with pytest.raises(ConfigError, match="WORKBENCH_AUTH_MODE"):
        Config.from_env({**BASE_ENV, "WORKBENCH_AUTH_MODE": "magic"})

    with pytest.raises(ConfigError, match="WORKBENCH_OIDC_ISSUER"):
        Config.from_env({
            **BASE_ENV,
            "WORKBENCH_AUTH_MODE": "proxy",
            "WORKBENCH_OIDC_ISSUER": "https://auth.example",
        })

    with pytest.raises(ConfigError, match="WORKBENCH_AUTH_MODE=local"):
        Config.from_env({
            **BASE_ENV,
            "WORKBENCH_AUTH_MODE": "local",
            "WORKBENCH_PASSWORD_HASH": "scrypt$x",
            "WORKBENCH_PROXY_AUTH_USER_HEADER": "X-authentik-username",
        })


# Group parsing & identity construction


@pytest.mark.parametrize(("raw", "want"), [
    (None, ()),
    ("", ()),
    ("approvers", ("approvers",)),
    ("eng|approvers|authentik Admins", ("eng", "approvers", "authentik Admins")),
    ("eng, approvers , ", ("eng", "approvers")),
])
def test_parse_proxy_groups(raw, want):
    assert parse_proxy_groups(raw) == want


def test_proxy_identity_missing_or_blank_user_returns_none():
    assert proxy_identity(user=None) is None
    assert proxy_identity(user="   ") is None


def test_proxy_identity_maps_approver_and_planner_roles():
    approver = proxy_identity(
        user="brian",
        groups="users|approvers",
        email="brian@example.com",
        name="Brian",
        uid="uid-42",
        approver_group="approvers",
    )
    assert approver is not None
    assert approver.iss == "proxy"
    assert approver.sub == "uid-42"
    assert approver.name == "Brian"
    assert approver.email == "brian@example.com"
    assert approver.roles == (PLANNER, APPROVER)
    assert approver.mode == "proxy"

    planner = proxy_identity(user="alice", groups="users", approver_group="approvers")
    assert planner is not None
    assert planner.sub == "alice"
    assert planner.name == "alice"
    assert planner.roles == (PLANNER,)

    restricted_outsider = proxy_identity(
        user="guest",
        groups="visitors",
        approver_group="approvers",
        planner_group="planners",
    )
    assert restricted_outsider is not None
    assert restricted_outsider.roles == ()


# HTTP routes in proxy mode


@pytest.fixture
def proxy_app(store):
    store.plan([])
    cfg = make_config(
        store.root,
        password_hash="",
        auth_mode="proxy",
        proxy_auth_user_header="X-authentik-username",
        proxy_auth_groups_header="X-authentik-groups",
        proxy_auth_email_header="X-authentik-email",
        proxy_auth_name_header="X-authentik-name",
        proxy_auth_uid_header="X-authentik-uid",
        proxy_auth_approver_group="approvers,authentik Admins",
    )
    app = create_app(cfg)
    app.add_api_route(
        "/api/test-planner",
        lambda: {"ok": True},
        dependencies=[Depends(app.state.require_role(PLANNER))],
    )
    app.add_api_route(
        "/api/test-approver",
        lambda: {"ok": True},
        dependencies=[Depends(app.state.require_role(APPROVER))],
    )
    return app


def test_proxy_mode_reports_mode_and_disables_password_and_oidc_login(proxy_app):
    client = TestClient(proxy_app)
    assert client.get("/api/auth/mode").json() == {"mode": "proxy"}
    assert client.post("/api/login", json={"password": PASSWORD}).status_code == 404
    assert client.get("/api/auth/login", follow_redirects=False).status_code == 404
    assert client.get("/api/auth/callback", follow_redirects=False).status_code == 404


def test_proxy_mode_rejects_missing_user_header_even_with_local_cookie(proxy_app):
    client = TestClient(proxy_app)
    assert client.get("/api/me").status_code == 401
    assert client.get("/api/test-planner").status_code == 401
    assert client.get("/api/test-approver").status_code == 401

    # A valid signed session cookie must NOT bypass proxy-header authentication.
    token = Sessions("test-secret", 3600).issue(local_identity())
    client.cookies.set(COOKIE_NAME, token)
    assert client.get("/api/me").status_code == 401
    assert client.get("/api/test-planner").status_code == 401


def test_proxy_mode_authenticates_approver_and_planner_from_headers(proxy_app):
    client = TestClient(proxy_app)

    # Authentik admin/approver gets both planner and approver roles.
    approver_headers = {
        "X-authentik-username": "brian",
        "X-authentik-groups": "users|authentik Admins",
        "X-authentik-email": "brian@pellr.com",
        "X-authentik-name": "Brian Cappello",
        "X-authentik-uid": "ak-101",
    }
    me = client.get("/api/me", headers=approver_headers)
    assert me.status_code == 200
    assert me.json() == {
        "signed_in": True,
        "mode": "proxy",
        "identity": {
            "name": "Brian Cappello",
            "email": "brian@pellr.com",
            "roles": [PLANNER, APPROVER],
            "id": "proxy|ak-101",
        },
    }
    assert client.get("/api/test-planner", headers=approver_headers).status_code == 200
    assert client.get("/api/test-approver", headers=approver_headers).status_code == 200

    # Non-approver gets planner role only; approver routes return 403.
    planner_headers = {
        "X-authentik-username": "alice",
        "X-authentik-groups": "developers",
        "X-authentik-email": "alice@pellr.com",
    }
    me_planner = client.get("/api/me", headers=planner_headers)
    assert me_planner.status_code == 200
    assert me_planner.json()["identity"]["roles"] == [PLANNER]
    assert client.get("/api/test-planner", headers=planner_headers).status_code == 200
    forbidden = client.get("/api/test-approver", headers=planner_headers)
    assert forbidden.status_code == 403
    assert forbidden.json()["error"]["code"] == "role_required"


def test_proxy_mode_explicit_planner_group_denies_unmapped_users(store):
    store.plan([])
    cfg = make_config(
        store.root,
        password_hash="",
        auth_mode="proxy",
        proxy_auth_user_header="X-Forwarded-User",
        proxy_auth_groups_header="X-Forwarded-Groups",
        proxy_auth_planner_group="planners",
        proxy_auth_approver_group="approvers",
    )
    app = create_app(cfg)
    app.add_api_route("/api/test-planner", lambda: {"ok": True}, dependencies=[Depends(app.state.require_role(PLANNER))])
    client = TestClient(app)

    r_denied = client.get("/api/test-planner", headers={"X-Forwarded-User": "bob", "X-Forwarded-Groups": "other"})
    assert r_denied.status_code == 403
    assert r_denied.json()["error"]["code"] == "role_required"

    r_ok = client.get("/api/test-planner", headers={"X-Forwarded-User": "bob", "X-Forwarded-Groups": "other, planners"})
    assert r_ok.status_code == 200


def test_serve_allows_proxy_auth_off_loopback_without_allow_local_mode(monkeypatch):
    import uvicorn

    from workbench.cli import main

    ran = []
    monkeypatch.setattr(uvicorn, "run", lambda *a, **k: ran.append(k["host"]))
    for k, v in {**BASE_ENV, "WORKBENCH_AUTH_MODE": "proxy"}.items():
        monkeypatch.setenv(k, v)
    for k in ("WORKBENCH_PASSWORD_HASH", "WORKBENCH_OIDC_ISSUER", "WORKBENCH_ALLOW_LOCAL_MODE"):
        monkeypatch.delenv(k, raising=False)
    assert main(["serve", "--host", "0.0.0.0"]) == 0
    assert ran == ["0.0.0.0"]


def test_local_mode_remains_unchanged_for_dev(config):
    client = TestClient(create_app(config))
    assert client.get("/api/auth/mode").json() == {"mode": "local"}
    assert client.get("/api/me").status_code == 401
    sign_in(client)
    me = client.get("/api/me").json()
    assert me["signed_in"] is True
    assert me["mode"] == "local"
    assert me["identity"]["roles"] == [PLANNER, APPROVER]
