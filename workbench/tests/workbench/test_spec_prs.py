"""Tests for open spec-store PR review routes and ``ao spec-prs`` CLI."""

from __future__ import annotations

import asyncio
import io
import json
import subprocess

import httpx
from fastapi.testclient import TestClient

from workbench.ao_cli import EXIT_OK, run_async
from workbench.app import create_app
from workbench.delivery import GitHubClient
from workbench.spec_prs import detect_spec_store_repo, parse_repo_slug
from tests.conftest import breakdown, deliverable
from tests.workbench.conftest import make_config
from tests.workbench.fake_sortie import FakeSortie


def _fake_github_transport(pulls_by_repo: dict[str, list[dict]], files_by_pr: dict[int, list[dict]]) -> httpx.MockTransport:
    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        parts = [p for p in path.split("/") if p]
        if len(parts) == 4 and parts[0] == "repos" and parts[3] == "pulls":
            slug = f"{parts[1]}/{parts[2]}"
            return httpx.Response(200, json=pulls_by_repo.get(slug, []))
        if len(parts) == 5 and parts[0] == "repos" and parts[3] == "pulls":
            slug = f"{parts[1]}/{parts[2]}"
            num = int(parts[4])
            for pr in pulls_by_repo.get(slug, []):
                if int(pr["number"]) == num:
                    return httpx.Response(200, json=pr)
            return httpx.Response(404, json={"message": "Not Found"})
        if len(parts) == 6 and parts[0] == "repos" and parts[3] == "pulls" and parts[5] == "files":
            num = int(parts[4])
            return httpx.Response(200, json=files_by_pr.get(num, []))
        return httpx.Response(404, json={"message": f"unexpected {path}"})

    return httpx.MockTransport(handler)


def test_parse_repo_slug_handles_slug_https_and_ssh():
    assert parse_repo_slug("ortusnova/ortus-nova-specs") == ("ortusnova", "ortus-nova-specs")
    assert parse_repo_slug("https://github.com/ortusnova/ortus-nova-specs.git") == ("ortusnova", "ortus-nova-specs")
    assert parse_repo_slug("git@github.com:ortusnova/ortus-nova-specs.git") == ("ortusnova", "ortus-nova-specs")
    assert parse_repo_slug("") is None


def test_detect_spec_store_repo_from_git_origin(tmp_path):
    repo = tmp_path / "specs"
    repo.mkdir()
    subprocess.run(["git", "-C", str(repo), "init", "-q"], check=True)
    subprocess.run(["git", "-C", str(repo), "remote", "add", "origin", "git@github.com:ortusnova/ortus-nova-specs.git"], check=True)
    assert detect_spec_store_repo(repo) == ("ortusnova", "ortus-nova-specs")
    assert detect_spec_store_repo(repo, configured="custom/repo") == ("custom", "repo")


def test_v1_spec_prs_list_and_approve_handoff(store, tmp_path):
    store.plan([("billing", [])])
    store.change("billing", breakdown(deliverable("a", covers=["billing/x#A"])))
    subprocess.run(["git", "-C", str(store.root), "init", "-q", "-b", "main"], check=True)
    subprocess.run(["git", "-C", str(store.root), "remote", "add", "origin", "https://github.com/ortusnova/ortus-nova-specs.git"], check=True)

    pulls = {
        "ortusnova/ortus-nova-specs": [
            {
                "number": 224,
                "state": "open",
                "title": "feat(specs): interactive sandbox sessions",
                "html_url": "https://github.com/ortusnova/ortus-nova-specs/pull/224",
                "draft": False,
                "user": {"login": "brian"},
                "head": {"ref": "feat/interactive-sandbox-sessions-specs", "sha": "abc1234"},
                "base": {"ref": "main"},
                "updated_at": "2026-12-12T12:00:00Z",
            },
            {
                "number": 223,
                "state": "closed",
                "title": "old closed PR",
                "html_url": "https://github.com/ortusnova/ortus-nova-specs/pull/223",
                "draft": False,
                "user": {"login": "brian"},
                "head": {"ref": "old", "sha": "def5678"},
                "base": {"ref": "main"},
                "updated_at": "2026-12-11T12:00:00Z",
            },
        ],
    }
    files = {
        224: [
            {"filename": "openspec/changes/interactive-sandbox-sessions/proposal.md"},
            {"filename": "openspec/changes/interactive-sandbox-sessions/breakdown.yaml"},
            {"filename": "openspec/changes/personal-data-sync-workspaces/breakdown.yaml"},
        ],
    }
    gh = GitHubClient(token="tok", transport=_fake_github_transport(pulls, files))
    cfg = make_config(
        store.root,
        home=tmp_path / "home",
        runtime_dir=tmp_path / "run",
        auth_mode="proxy",
        password_hash="",
        plan_root_key="SHA256:rootkey123",
    )
    app = create_app(cfg, sortie=FakeSortie().client(), github=gh)
    headers = {"X-authentik-username": "brian", "X-authentik-groups": "approvers"}

    with TestClient(app) as client:
        r = client.get("/api/v1/spec-prs", headers=headers)
        assert r.status_code == 200, r.text
        doc = r.json()
        assert doc["repository"] == "ortusnova/ortus-nova-specs"
        assert doc["total"] == 2
        pr = doc["pulls"][0]
        assert pr["number"] == 224
        assert pr["changes"] == ["interactive-sandbox-sessions", "personal-data-sync-workspaces"]
        assert pr["has_breakdown"] is True
        assert pr["approve_command"] == "planlib approve-pr 224 --root-key SHA256:rootkey123"
        assert pr["git_merge_command"] == "git merge --no-ff -S origin/feat/interactive-sandbox-sessions-specs"

        # Approve returns 409 signed_decisions with one-step hardware-signed merge command.
        a = client.post("/api/v1/spec-prs/224/approve", headers=headers)
        assert a.status_code == 409
        err = a.json()["error"]
        assert err["code"] == "signed_decisions"
        assert err["command"] == "planlib approve-pr 224 --root-key SHA256:rootkey123"

        # Closed PR returns 409 pr_not_open.
        closed = client.post("/api/v1/spec-prs/223/approve", headers=headers)
        assert closed.status_code == 409
        assert closed.json()["error"]["code"] == "pr_not_open"


def test_ao_spec_prs_cli_renders_human_and_json():
    payload = {
        "repository": "ortusnova/ortus-nova-specs",
        "total": 1,
        "pulls": [
            {
                "number": 224,
                "title": "feat(specs): interactive sandbox sessions",
                "url": "https://github.com/ortusnova/ortus-nova-specs/pull/224",
                "draft": False,
                "changes": ["interactive-sandbox-sessions"],
                "approve_command": "planlib approve-pr 224 --root-key SHA256:abc",
            },
        ],
    }

    def handler(request: httpx.Request) -> httpx.Response:
        assert request.url.path == "/api/v1/spec-prs"
        return httpx.Response(200, json=payload)

    transport = httpx.MockTransport(handler)
    out = io.StringIO()
    err = io.StringIO()
    rc = asyncio.run(run_async(
        ["--url", "https://workbench.example", "spec-prs"],
        env={},
        transport=transport,
        stdout=out,
        stderr=err,
    ))
    assert rc == EXIT_OK, err.getvalue()
    text = out.getvalue()
    assert "#224" in text
    assert "interactive-sandbox-sessions" in text
    assert "planlib approve-pr 224" in text

    out_json = io.StringIO()
    rc2 = asyncio.run(run_async(
        ["--url", "https://workbench.example", "spec-prs", "--json"],
        env={},
        transport=transport,
        stdout=out_json,
        stderr=io.StringIO(),
    ))
    assert rc2 == EXIT_OK
    assert json.loads(out_json.getvalue())["total"] == 1
