"""Tests for read-only internal planning-store snapshot (`GET /api/v1/planning-store/snapshot`)."""

from __future__ import annotations

from pathlib import Path

from fastapi.testclient import TestClient

from tests.workbench.conftest import make_config, sign_in
from workbench.app import create_app


def test_planning_store_snapshot_auth_and_contents(tmp_path: Path):
    store_root = tmp_path / "store"
    store_root.mkdir(parents=True, exist_ok=True)
    cfg = make_config(
        store_root,
        home=tmp_path / "wb-home",
        sortie_token="internal-ctrl-token-xyz",
    )
    (store_root / "goals.yaml").write_text(
        "schema_version: 1\nnode:\n  id: ortus-nova-metal\ngoals: []\n",
        encoding="utf-8",
    )
    active_dir = store_root / "openspec" / "changes" / "sample-change"
    active_dir.mkdir(parents=True, exist_ok=True)
    (active_dir / "proposal.md").write_text("# Sample\n", encoding="utf-8")
    (active_dir / "tasks.md").write_text("- [ ] 1.1 Work\n", encoding="utf-8")

    arch_dir = store_root / "openspec" / "changes" / "archive" / "2026-12-10-old-change"
    arch_dir.mkdir(parents=True, exist_ok=True)
    (arch_dir / "proposal.md").write_text("# Old\n", encoding="utf-8")

    app = create_app(cfg)
    with TestClient(app) as client:
        # 1. Unauthenticated and wrong-token requests are refused fail-closed.
        assert client.get("/api/v1/planning-store/snapshot").status_code == 401
        assert (
            client.get(
                "/api/v1/planning-store/snapshot",
                headers={"Authorization": "Bearer wrong-token"},
            ).status_code
            == 401
        )

        # 2. Internal control-plane bearer token succeeds without session cookie.
        resp = client.get(
            "/api/v1/planning-store/snapshot",
            headers={"Authorization": "Bearer internal-ctrl-token-xyz"},
        )
        assert resp.status_code == 200
        body = resp.json()
        assert "ortus-nova-metal" in body["goals_yaml"]
        assert body["files"]["goals.yaml"] == body["goals_yaml"]
        by_id = {c["id"]: c for c in body["changes"]}
        assert "sample-change" in by_id
        assert by_id["sample-change"]["archived"] is False
        assert "- [ ] 1.1 Work" in by_id["sample-change"]["tasks_markdown"]
        assert "old-change" in by_id
        assert by_id["old-change"]["archived"] is True
        assert by_id["old-change"]["archive_name"] == "2026-12-10-old-change"

        # 3. Signed-in planner session also succeeds.
        sign_in(client)
        assert client.get("/api/v1/planning-store/snapshot").status_code == 200
