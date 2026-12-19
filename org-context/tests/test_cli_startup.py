"""Regression test: periodic `org-context serve` binds /healthz before initial index finishes."""

from __future__ import annotations

import json
import socket
import threading
import time
from pathlib import Path
from typing import Any

import httpx

from org_context import cli


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def test_serve_with_periodic_interval_binds_healthz_before_slow_initial_index(
    tmp_path: Path, monkeypatch: Any
) -> None:
    sources_cfg = tmp_path / "sources.json"
    sources_cfg.write_text(
        json.dumps(
            {
                "sources": [
                    {
                        "id": "slow-repo",
                        "name": "slow-repo",
                        "repo_url": "https://example.invalid/slow.git",
                        "acl_scope": "public",
                    }
                ]
            }
        ),
        encoding="utf-8",
    )

    index_started = threading.Event()
    release_index = threading.Event()

    class _SlowIndexer:
        def __init__(self, *_a: Any, **_kw: Any) -> None:
            pass

        def index_all(self, _sources: Any) -> Any:
            index_started.set()
            release_index.wait(timeout=10.0)

            class _Report:
                def as_dict(self) -> dict[str, Any]:
                    return {"totals": {"documents_indexed": 0}}

            return _Report()

    monkeypatch.setattr(cli, "GitIndexer", _SlowIndexer)
    monkeypatch.setattr(cli.signal, "signal", lambda *_a, **_kw: None)

    port = _free_port()
    db_path = tmp_path / "orgctx.sqlite"
    stop_holder: list[Any] = []
    real_create = cli.create_http_server

    def _capture_server(*args: Any, **kwargs: Any) -> Any:
        srv = real_create(*args, **kwargs)
        stop_holder.append(srv)
        return srv

    monkeypatch.setattr(cli, "create_http_server", _capture_server)

    env = {
        "ORG_CONTEXT_SQLITE_PATH": str(db_path),
        "ORG_CONTEXT_AUTH_MODE": "static",
        "ORG_CONTEXT_STATIC_TOKENS": json.dumps({"tok": {"role": "operator"}}),
    }

    t = threading.Thread(
        target=cli.main,
        args=(
            [
                "serve",
                "--host=127.0.0.1",
                f"--port={port}",
                "--index-config=" + str(sources_cfg),
                "--index-interval=300",
            ],
        ),
        kwargs={"env": env},
        daemon=True,
    )
    t.start()
    try:
        deadline = time.monotonic() + 5.0
        health_ok = False
        while time.monotonic() < deadline:
            try:
                r = httpx.get(f"http://127.0.0.1:{port}/healthz", timeout=0.5)
                if r.status_code == 200:
                    health_ok = True
                    break
            except httpx.HTTPError:
                time.sleep(0.05)
        assert health_ok, "/healthz must respond 200 while slow initial index is still running"
        assert index_started.wait(timeout=2.0), "background initial index must start automatically"
    finally:
        release_index.set()
        if stop_holder:
            stop_holder[0].shutdown()
        t.join(timeout=5.0)
