"""Tests for browser client-error telemetry ingestion (`POST /api/v1/telemetry/client-error`)."""

from __future__ import annotations

import json
import logging

from fastapi.testclient import TestClient

from tests.workbench.conftest import make_config, sign_in
from workbench.app import create_app


def test_client_error_endpoint_logs_structured_event_and_throttles(tmp_path, caplog):
    cfg = make_config(tmp_path)
    app = create_app(cfg)
    with TestClient(app) as client:
        # Unauthenticated clients are refused fail-closed.
        unauth = client.post("/api/v1/telemetry/client-error", json={"kind": "api", "message": "boom"})
        assert unauth.status_code == 401

        sign_in(client)
        with caplog.at_level(logging.WARNING, logger="workbench.v1_routes"):
            resp = client.post(
                "/api/v1/telemetry/client-error",
                json={
                    "kind": "api_network",
                    "message": "NetworkError when attempting to fetch resource",
                    "path": "/api/projects/store/workers/foo/messages",
                    "route": "#/p/store/graph",
                    "status": 0,
                    "count": 2,
                },
            )
        assert resp.status_code == 202
        assert resp.json() == {"accepted": True}

        records = [r for r in caplog.records if "workbench.client_error" in r.getMessage()]
        assert len(records) == 1
        prefix = "workbench.client_error "
        msg = records[0].getMessage()
        parsed = json.loads(msg[msg.index(prefix) + len(prefix):])
        assert parsed["kind"] == "api_network"
        assert parsed["path"] == "/api/projects/store/workers/foo/messages"
        assert parsed["count"] == 2

        # Flood protection throttles after window cap without failing the browser.
        throttled = False
        for _ in range(35):
            r = client.post("/api/v1/telemetry/client-error", json={"kind": "runtime", "message": "loop"})
            assert r.status_code == 202
            if r.json().get("throttled"):
                throttled = True
                break
        assert throttled is True


def test_chat_drawer_css_prevents_worker_footer_clipping():
    """ContextCard and Transcript must shrink cleanly inside chat-pane so footer buttons are never clipped."""
    import re
    from pathlib import Path

    components = Path(__file__).resolve().parents[2] / "frontend" / "src" / "components"
    context_css = (components / "ContextCard.svelte").read_text(encoding="utf-8")
    transcript_css = (components / "Transcript.svelte").read_text(encoding="utf-8")
    shell_css = (components / "Shell.svelte").read_text(encoding="utf-8")

    assert re.search(r"\.context\s*\{[^}]*flex:\s*0 1 auto;[^}]*max-height:\s*48%", context_css)
    assert re.search(r"\.log\s*\{[^}]*flex:\s*1 1 0;[^}]*min-height:\s*48px", transcript_css)
    assert re.search(r"\.chat-pane\s*\{[^}]*overflow:\s*hidden", shell_css)
