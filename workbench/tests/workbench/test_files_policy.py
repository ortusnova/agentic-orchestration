"""Tests for fail-closed files:// Space ACL and session_profiles validation in workbench."""

from __future__ import annotations

import yaml
import pytest
from fastapi.testclient import TestClient

from tests.workbench.conftest import make_config
from workbench.app import create_app
from workbench.auth import Identity, proxy_identity
from workbench.config import Config
from workbench.files_policy import (
    FilesBindingError,
    FilesBindingRequest,
    FilesPolicyConfig,
    FilesPolicyEngine,
    parse_files_uri,
)


def _sample_policy_dict() -> dict:
    return {
        "session_profiles": {
            "interactive-ro": {
                "allowed_modes": ["ro"],
                "allow_files_bindings": True,
                "max_workspace_mb": 128,
                "max_bindings": 2,
                "token_ttl_seconds": 600,
            },
            "interactive-rw": {
                "allowed_modes": ["ro", "rw"],
                "allow_files_bindings": True,
                "max_workspace_mb": 256,
                "max_bindings": 4,
                "token_ttl_seconds": 900,
            },
            "personal-only": {
                "allowed_modes": ["ro", "rw"],
                "allow_files_bindings": True,
                "allowed_spaces": ["$self"],
                "max_workspace_mb": 64,
            },
            "no-files": {
                "allowed_modes": [],
                "allow_files_bindings": False,
                "max_workspace_mb": 64,
            },
            "ops-only": {
                "allowed_modes": ["ro", "rw"],
                "required_groups": ["operators"],
                "max_workspace_mb": 128,
            },
        },
        "spaces": {
            "brian": {
                "owner_principal": "user:brian",
                "allowed_subpaths": ["ortus-nova", "notes"],
            },
            "alice": {
                "owner_principal": "user:alice",
            },
            "team-eng": {
                "allowed_groups": ["engineering"],
                "write_groups": ["eng-leads"],
            },
            "team-ops": {
                "allowed_groups": ["operators"],
                "group_access": "rw",
            },
        },
    }


def _make_engine(now: float = 1_700_000_000.0) -> FilesPolicyEngine:
    cfg = FilesPolicyConfig.from_dict(_sample_policy_dict())
    return FilesPolicyEngine(cfg, secret_key="unit-test-secret", clock=lambda: now)


def test_parse_files_uri_valid_and_traversal_refusal() -> None:
    p = parse_files_uri("files://brian/ortus-nova/docs/")
    assert p.space == "brian"
    assert p.subpath == "ortus-nova/docs"
    assert p.canonical_uri == "files://brian/ortus-nova/docs"

    root = parse_files_uri("files://team-eng")
    assert root.space == "team-eng"
    assert root.subpath == ""
    assert root.canonical_uri == "files://team-eng"

    bad_uris = [
        "",
        "https://brian/ortus-nova",
        "files://user:pw@brian/ortus-nova",
        "files://brian:8443/ortus-nova",
        "files://brian/ortus-nova?foo=1",
        "files://brian/ortus-nova#frag",
        "files://../alice",
        "files://brian/../alice",
        "files://brian/ortus-nova/../../alice",
        "files://brian/./ortus-nova",
        "files://brian//ortus-nova",
        "files://brian/%2e%2e/alice",
        "files://brian/a%2fb",
        "files://brian/a\\b",
        "files://brian/ortus-nova/%252e%252e/alice",
        "files://brian/null\x00byte",
    ]
    for uri in bad_uris:
        with pytest.raises(FilesBindingError):
            parse_files_uri(uri)


def test_authentik_user_and_group_space_acls_enforced_fail_closed() -> None:
    engine = _make_engine()
    brian = proxy_identity(user="brian", groups="engineering|approvers")
    alice = proxy_identity(user="alice", groups="engineering|approvers")
    carol = proxy_identity(user="carol", groups="engineering|eng-leads")
    bob = proxy_identity(user="bob", groups="finance")

    assert brian is not None and alice is not None and carol is not None and bob is not None
    assert brian.principal == "user:brian"
    assert brian.groups == ("engineering", "approvers")

    # Owner can bind allowed subpath rw on personal space.
    grant = engine.mint_capability_grant(
        brian,
        "interactive-rw",
        [FilesBindingRequest(uri="files://brian/ortus-nova", mode="rw")],
        session_id="sess-brian-1",
    )
    assert grant.principal == "user:brian"
    assert grant.bindings[0].uri == "files://brian/ortus-nova"
    assert grant.bindings[0].mode == "rw"
    assert grant.bindings[0].max_workspace_mb == 256
    verified = engine.verify_capability_grant(grant.token)
    assert verified is not None
    assert verified["grant_id"] == grant.grant_id
    assert verified["principal"] == "user:brian"

    # Owner cannot bind outside Space allowed_subpaths.
    with pytest.raises(FilesBindingError) as exc:
        engine.validate_bindings(
            brian,
            "interactive-rw",
            [FilesBindingRequest(uri="files://brian/taxes", mode="ro")],
        )
    assert exc.value.status == 403 and exc.value.code == "space_acl_denied"

    # Cross-user isolation: even an approver (alice) cannot bind brian's private space.
    with pytest.raises(FilesBindingError) as exc:
        engine.mint_capability_grant(
            alice,
            "interactive-rw",
            [FilesBindingRequest(uri="files://brian/ortus-nova", mode="ro")],
        )
    assert exc.value.status == 403 and exc.value.code == "space_acl_denied"

    # Group ACLs: alice (engineering) has ro on team-eng, NOT rw; carol (eng-leads) has rw.
    _, ro_bindings = engine.validate_bindings(
        alice,
        "interactive-rw",
        [FilesBindingRequest(uri="files://team-eng/specs", mode="ro")],
    )
    assert ro_bindings[0].mode == "ro"

    with pytest.raises(FilesBindingError) as exc:
        engine.validate_bindings(
            alice,
            "interactive-rw",
            [FilesBindingRequest(uri="files://team-eng/specs", mode="rw")],
        )
    assert exc.value.status == 403 and exc.value.code == "space_acl_denied"

    _, rw_bindings = engine.validate_bindings(
        carol,
        "interactive-rw",
        [FilesBindingRequest(uri="files://team-eng/specs", mode="rw")],
    )
    assert rw_bindings[0].mode == "rw"

    # Unentitled group (bob/finance) is refused on team-eng and undeclared spaces fail closed.
    for target_uri in ("files://team-eng", "files://undeclared-space/docs"):
        with pytest.raises(FilesBindingError) as exc:
            engine.validate_bindings(
                bob,
                "interactive-rw",
                [FilesBindingRequest(uri=target_uri, mode="ro")],
            )
        assert exc.value.status == 403 and exc.value.code == "space_acl_denied"


def test_session_profiles_ro_rw_and_bounds_enforced_fail_closed() -> None:
    engine = _make_engine()
    brian = proxy_identity(user="brian", groups="engineering")
    assert brian is not None

    # Unknown profile fails closed.
    with pytest.raises(FilesBindingError) as exc:
        engine.validate_bindings(
            brian,
            "nonexistent-profile",
            [FilesBindingRequest(uri="files://brian/ortus-nova", mode="ro")],
        )
    assert exc.value.status == 403 and exc.value.code == "unknown_session_profile"

    # Profile disallowing files:// bindings fails closed.
    with pytest.raises(FilesBindingError) as exc:
        engine.validate_bindings(
            brian,
            "no-files",
            [FilesBindingRequest(uri="files://brian/ortus-nova", mode="ro")],
        )
    assert exc.value.status == 403 and exc.value.code == "files_binding_disallowed"

    # Read-only profile permits ro and refuses rw fail-closed.
    _, ok_ro = engine.validate_bindings(
        brian,
        "interactive-ro",
        [FilesBindingRequest(uri="files://brian/ortus-nova", mode="ro")],
    )
    assert ok_ro[0].mode == "ro" and ok_ro[0].max_workspace_mb == 128

    with pytest.raises(FilesBindingError) as exc:
        engine.mint_capability_grant(
            brian,
            "interactive-ro",
            [FilesBindingRequest(uri="files://brian/ortus-nova", mode="rw")],
        )
    assert exc.value.status == 403 and exc.value.code == "mode_not_permitted"

    # Profile $self space restriction allows personal space and refuses team space.
    _, ok_self = engine.validate_bindings(
        brian,
        "personal-only",
        [FilesBindingRequest(uri="files://brian/ortus-nova", mode="rw")],
    )
    assert ok_self[0].space == "brian"

    with pytest.raises(FilesBindingError) as exc:
        engine.validate_bindings(
            brian,
            "personal-only",
            [FilesBindingRequest(uri="files://team-eng", mode="ro")],
        )
    assert exc.value.status == 403 and exc.value.code == "profile_space_denied"

    # Profile required_groups refuses caller missing required Authentik group.
    with pytest.raises(FilesBindingError) as exc:
        engine.validate_bindings(
            brian,
            "ops-only",
            [FilesBindingRequest(uri="files://brian/ortus-nova", mode="ro")],
        )
    assert exc.value.status == 403 and exc.value.code == "profile_group_denied"

    # Exceeding max_workspace_mb fails closed.
    with pytest.raises(FilesBindingError) as exc:
        engine.validate_bindings(
            brian,
            "interactive-ro",
            [FilesBindingRequest(uri="files://brian/ortus-nova", mode="ro", max_workspace_mb=512)],
        )
    assert exc.value.status == 403 and exc.value.code == "workspace_limit_exceeded"

    # Duplicate mount paths fail closed.
    with pytest.raises(FilesBindingError) as exc:
        engine.validate_bindings(
            brian,
            "interactive-rw",
            [
                FilesBindingRequest(uri="files://brian/ortus-nova", mode="ro", mount_path="/workspace"),
                FilesBindingRequest(uri="files://brian/notes", mode="ro", mount_path="/workspace"),
            ],
        )
    assert exc.value.status == 400 and exc.value.code == "duplicate_mount_path"


def test_http_routes_enforce_authentik_proxy_acls_before_minting_grants(tmp_path) -> None:
    policy_file = tmp_path / "files-policy.yaml"
    policy_file.write_text(yaml.safe_dump(_sample_policy_dict()), encoding="utf-8")

    cfg = Config.from_env(
        {
            "WORKBENCH_HOME": str(tmp_path / "home"),
            "WORKBENCH_SORTIE_URL": "http://127.0.0.1:9",
            "WORKBENCH_SECRET_KEY": "http-test-secret",
            "WORKBENCH_AUTH_MODE": "proxy",
            "WORKBENCH_FILES_POLICY_FILE": str(policy_file),
        }
    )
    app = create_app(cfg)
    client = TestClient(app)

    brian_headers = {
        "X-authentik-username": "brian",
        "X-authentik-groups": "engineering|approvers",
    }
    alice_headers = {
        "X-authentik-username": "alice",
        "X-authentik-groups": "engineering|approvers",
    }

    # Unauthenticated request is rejected with 401.
    r_unauth = client.post(
        "/api/v1/sessions/capability-grants",
        json={"profile": "interactive-rw", "bindings": [{"uri": "files://brian/ortus-nova", "mode": "rw"}]},
    )
    assert r_unauth.status_code == 401

    # Brian mints a grant for his own scoped personal folder in rw mode.
    r_ok = client.post(
        "/api/v1/sessions/capability-grants",
        headers=brian_headers,
        json={
            "profile": "interactive-rw",
            "session_id": "sess-123",
            "bindings": [{"uri": "files://brian/ortus-nova", "mode": "rw", "max_workspace_mb": 128}],
        },
    )
    assert r_ok.status_code == 201
    body = r_ok.json()
    assert body["principal"] == "user:brian"
    assert body["profile"] == "interactive-rw"
    assert body["bindings"] == [
        {
            "uri": "files://brian/ortus-nova",
            "space": "brian",
            "subpath": "ortus-nova",
            "mode": "rw",
            "mount_path": "/workspace",
            "max_workspace_mb": 128,
        }
    ]
    assert app.state.files_policy.verify_capability_grant(body["grant_token"]) is not None

    # Alice is refused 403 when attempting to bind brian's space; no grant is minted.
    r_cross = client.post(
        "/api/v1/sessions/capability-grants",
        headers=alice_headers,
        json={"profile": "interactive-rw", "bindings": [{"uri": "files://brian/ortus-nova", "mode": "ro"}]},
    )
    assert r_cross.status_code == 403
    assert r_cross.json()["error"]["code"] == "space_acl_denied"

    # Brian is refused 403 when requesting rw under interactive-ro profile.
    r_mode = client.post(
        "/api/v1/sessions/capability-grants",
        headers=brian_headers,
        json={"profile": "interactive-ro", "bindings": [{"uri": "files://brian/ortus-nova", "mode": "rw"}]},
    )
    assert r_mode.status_code == 403
    assert r_mode.json()["error"]["code"] == "mode_not_permitted"

    # Traversal URI is refused 400 fail-closed.
    r_trav = client.post(
        "/api/v1/sessions/validate-bindings",
        headers=brian_headers,
        json={"profile": "interactive-rw", "bindings": [{"uri": "files://brian/ortus-nova/../../alice", "mode": "ro"}]},
    )
    assert r_trav.status_code == 400
    assert r_trav.json()["error"]["code"] == "path_traversal"


def test_default_unconfigured_files_policy_fails_closed(tmp_path) -> None:
    cfg = make_config(tmp_path)
    app = create_app(cfg)
    engine: FilesPolicyEngine = app.state.files_policy
    who = Identity(iss="proxy", sub="brian", name="Brian", email="", roles=("planner",), mode="proxy", username="brian")
    with pytest.raises(FilesBindingError) as exc:
        engine.mint_capability_grant(
            who,
            "interactive-rw",
            [FilesBindingRequest(uri="files://brian/ortus-nova", mode="ro")],
        )
    assert exc.value.status == 403
    assert exc.value.code == "unknown_session_profile"
