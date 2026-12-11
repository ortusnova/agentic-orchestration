"""End-to-end integration tests with real Git repos, HTTP cp-egress/Sortie mocks, and CLI."""

from __future__ import annotations

import json
import socket
import subprocess
import sys
import threading
import time
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

import httpx
import pytest

from org_context import (
    CallerACL,
    CpEgressEmbedder,
    EmbeddingConfig,
    HybridSearcher,
    SQLiteContextStore,
)
from org_context.cli import main as cli_main
from org_context.mcp_server import (
    AuthenticatorConfig,
    MCPServerConfig,
    OrgContextAuthenticator,
    OrgContextMCPServer,
    SortieIntrospector,
    create_http_server,
)


def _git(repo: Path, *args: str) -> str:
    res = subprocess.run(
        ["git", *args],
        cwd=str(repo),
        check=True,
        capture_output=True,
        text=True,
        env={
            "PATH": "/usr/bin:/bin:/usr/local/bin",
            "GIT_AUTHOR_NAME": "E2E Test",
            "GIT_AUTHOR_EMAIL": "e2e@example.com",
            "GIT_COMMITTER_NAME": "E2E Test",
            "GIT_COMMITTER_EMAIL": "e2e@example.com",
        },
    )
    return res.stdout.strip()


def _write(path: Path, content: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(content, encoding="utf-8")


class _MockBackendState:
    def __init__(self) -> None:
        self.embed_requests: list[dict[str, Any]] = []
        self.embed_headers: list[dict[str, str]] = []
        self.introspect_requests: list[str] = []


def _start_mock_cp_egress_and_sortie(
    state: _MockBackendState,
    *,
    sortie_control_token: str,
    require_embed_auth: bool = False,
) -> tuple[ThreadingHTTPServer, str]:
    class _Handler(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
            return None

        def do_POST(self) -> None:  # noqa: N802
            length = int(self.headers.get("Content-Length", "0"))
            body = json.loads(self.rfile.read(length).decode("utf-8"))

            if self.path in ("/v1/embeddings", "/v1/llm/embeddings"):
                # Verify zero upstream provider API keys arrive in cp-egress requests.
                lower_hdrs = {k.lower(): v for k, v in self.headers.items()}
                assert "x-api-key" not in lower_hdrs
                if require_embed_auth and lower_hdrs.get("authorization") != (
                    f"Bearer {sortie_control_token}"
                ):
                    self._write_json(HTTPStatus.UNAUTHORIZED, '{"error":"unauthorized"}')
                    return
                state.embed_requests.append(body)
                state.embed_headers.append(lower_hdrs)
                inputs = body["input"]
                data = []
                for idx, text in enumerate(inputs):
                    lower = text.lower()
                    vec = [
                        1.0 if "cnpg" in lower or "pgvector" in lower else 0.1,
                        1.0 if "failover" in lower or "restore" in lower else 0.1,
                        1.0 if "workstream" in lower or "ws-1" in lower else 0.1,
                        1.0 if "breakglass" in lower or "secret" in lower else 0.1,
                    ]
                    data.append({"object": "embedding", "index": idx, "embedding": vec})
                resp = json.dumps({"object": "list", "model": body["model"], "data": data})
                self._write_json(HTTPStatus.OK, resp)
                return

            if self.path == "/api/v1/tokens/introspect":
                auth = self.headers.get("Authorization", "")
                if auth != f"Bearer {sortie_control_token}":
                    self._write_json(HTTPStatus.UNAUTHORIZED, '{"error":"unauthorized"}')
                    return
                tok = str(body.get("token", ""))
                state.introspect_requests.append(tok)
                if tok == "ws1-job-token":
                    self._write_json(
                        HTTPStatus.OK,
                        json.dumps(
                            {
                                "job": "ONS-201",
                                "attempt": 1,
                                "flow": "mcp",
                                "workstream_id": "ws-1",
                                "allowed_mcp": ["org-context"],
                            }
                        ),
                    )
                    return
                self._write_json(HTTPStatus.NOT_FOUND, '{"error":"unknown"}')
                return

            self._write_json(HTTPStatus.NOT_FOUND, '{"error":"not found"}')

        def _write_json(self, status: int, body: str) -> None:
            raw = body.encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

    srv = ThreadingHTTPServer(("127.0.0.1", 0), _Handler)
    srv.daemon_threads = True
    thread = threading.Thread(target=srv.serve_forever, daemon=True)
    thread.start()
    host, port = srv.server_address
    return srv, f"http://{host}:{port}"


def test_e2e_multi_commit_git_cli_index_and_http_mcp_server(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    repo = tmp_path / "org-specs-repo"
    repo.mkdir()
    _git(repo, "init", "-b", "main")
    _write(
        repo / "openspec" / "changes" / "org-context" / "proposal.md",
        "# Org Context Proposal\n\nLightweight CNPG pgvector + tsvector hybrid retrieval.\n",
    )
    _write(
        repo / "docs" / "adrs" / "0001-onyx-spike.md",
        "# ADR 0001: Onyx Spike\n\nOnyx ruled out due to JVM/Vespa RAM overhead.\n",
    )
    _write(
        repo / "docs" / "runbooks" / "cnpg-failover.md",
        "# CNPG Failover\n\n"
        "## Preflight\n\nCheck replication lag across CNPG pods.\n\n"
        "## Switchover\n\nPromote standby primary safely.\n",
    )
    _write(
        repo / "workstreams" / "ws-1" / "design.md",
        "# WS-1 Design\n\nWorkstream ws-1 CNPG failover automation spec.\n",
    )
    _write(
        repo / "workstreams" / "ws-2" / "secret.md",
        "# WS-2 Secret\n\nWorkstream ws-2 private roadmap.\n",
    )
    _write(
        repo / "private" / "ops-credentials.md",
        "# Private Ops\n\n"
        "Breakglass notes containing fj-raw-token-secret-42 and ghp_998877665544.\n",
    )
    _git(repo, "add", "-A")
    _git(repo, "commit", "-m", "initial org context corpus")

    sources_cfg = tmp_path / "sources.json"
    sources_cfg.write_text(
        json.dumps(
            {
                "sources": [
                    {
                        "id": "org-specs",
                        "name": "Org Specs & Runbooks",
                        "repo_url": str(repo),
                        "branch": "main",
                        "source_type": "specs",
                        "acl_scope": "public",
                        "path_acl_rules": [
                            {"pattern": "workstreams/ws-1/**", "acl_scope": "workstream:ws-1"},
                            {"pattern": "workstreams/ws-2/**", "acl_scope": "workstream:ws-2"},
                            {"pattern": "private/**", "acl_scope": "operator-private"},
                        ],
                    }
                ]
            }
        ),
        encoding="utf-8",
    )

    state = _MockBackendState()
    mock_srv, mock_url = _start_mock_cp_egress_and_sortie(
        state,
        sortie_control_token="ctrl-tok-1234",
    )

    sqlite_file = tmp_path / "org_context.sqlite3"
    workdir = tmp_path / "indexer-workdir"
    cli_env = {
        "ORG_CONTEXT_SQLITE_PATH": str(sqlite_file),
        "ORG_CONTEXT_EGRESS_URL": mock_url,
        "ORG_CONTEXT_EMBED_MODEL": "embed",
        "ORG_CONTEXT_EMBED_DIM": "4",
        "ORG_CONTEXT_WORKDIR": str(workdir),
        "ORG_CONTEXT_FORGEJO_TOKEN": "fj-raw-token-secret-42",
    }

    try:
        # 1. Run CLI migrate + initial index.
        assert cli_main(["migrate", "--json"], env=cli_env) == 0
        capsys.readouterr()

        assert (
            cli_main(["index", "--config", str(sources_cfg), "--json"], env=cli_env) == 0
        )
        rep1 = json.loads(capsys.readouterr().out)
        assert rep1["totals"]["documents_indexed"] == 6
        assert rep1["totals"]["documents_deleted"] == 0
        assert len(state.embed_requests) >= 1
        assert all(req["model"] == "embed" for req in state.embed_requests)

        # 2. Commit 2: edit one section of cnpg-failover.md, delete ADR 0001.
        _write(
            repo / "docs" / "runbooks" / "cnpg-failover.md",
            "# CNPG Failover\n\n"
            "## Preflight\n\nCheck replication lag across CNPG pods.\n\n"
            "## Switchover\n\nPromote standby primary and verify pgvector HNSW readiness.\n",
        )
        (repo / "docs" / "adrs" / "0001-onyx-spike.md").unlink()
        _git(repo, "add", "-A")
        _git(repo, "commit", "-m", "update switchover and remove onyx ADR")

        state.embed_requests.clear()
        assert (
            cli_main(["index", "--config", str(sources_cfg), "--json"], env=cli_env) == 0
        )
        rep2 = json.loads(capsys.readouterr().out)
        assert rep2["totals"]["documents_indexed"] == 1
        assert rep2["totals"]["documents_skipped"] == 4
        assert rep2["totals"]["documents_deleted"] == 1
        assert rep2["totals"]["chunks_reused"] == 1
        assert rep2["totals"]["chunks_embedded"] == 1
        assert len(state.embed_requests) == 1
        assert len(state.embed_requests[0]["input"]) == 1
        assert "pgvector HNSW readiness" in state.embed_requests[0]["input"][0]

        # 3. Serve the indexed SQLite DB over real loopback HTTP MCP server.
        with (
            SQLiteContextStore(sqlite_file, embedding_dimension=4) as store,
            CpEgressEmbedder(
                EmbeddingConfig(base_url=mock_url, model="embed", dimension=4)
            ) as embedder,
        ):
            searcher = HybridSearcher(store, embedder=embedder)
            introspector = SortieIntrospector(mock_url, "ctrl-tok-1234")
            auth = OrgContextAuthenticator(
                AuthenticatorConfig(
                    introspector=introspector,
                    operator_tokens=("op-root-tok",),
                )
            )
            mcp_app = OrgContextMCPServer(
                store,
                searcher,
                authenticator=auth,
                config=MCPServerConfig(
                    extra_secrets=("fj-raw-token-secret-42", "ctrl-tok-1234"),
                ),
            )
            httpd = create_http_server(mcp_app, host="127.0.0.1", port=0)
            mcp_thread = threading.Thread(target=httpd.serve_forever, daemon=True)
            mcp_thread.start()
            mcp_host, mcp_port = httpd.server_address
            mcp_url = f"http://{mcp_host}:{mcp_port}/mcp/org-context"

            try:
                with httpx.Client(timeout=5.0) as client:
                    # Sandboxed agent (ws-1)
                    sandbox_headers = {
                        "X-Sortie-Worker-Identity": "k8s-sandbox-01",
                        "Authorization": "Bearer ws1-job-token",
                    }
                    r_init = client.post(
                        mcp_url,
                        headers=sandbox_headers,
                        json={"jsonrpc": "2.0", "id": 1, "method": "initialize"},
                    )
                    assert r_init.status_code == 200
                    assert r_init.json()["result"]["protocolVersion"] == "2025-06-18"

                    r_search = client.post(
                        mcp_url,
                        headers=sandbox_headers,
                        json={
                            "jsonrpc": "2.0",
                            "id": 2,
                            "method": "tools/call",
                            "params": {
                                "name": "search_org_context",
                                "arguments": {"query": "CNPG pgvector failover"},
                            },
                        },
                    )
                    assert r_search.status_code == 200
                    hits_payload = json.loads(
                        r_search.json()["result"]["content"][0]["text"]
                    )
                    doc_ids = {h["doc_id"] for h in hits_payload["hits"]}
                    assert "org-specs:docs/runbooks/cnpg-failover.md" in doc_ids
                    assert "org-specs:workstreams/ws-1/design.md" in doc_ids
                    assert "org-specs:workstreams/ws-2/secret.md" not in doc_ids
                    assert "org-specs:private/ops-credentials.md" not in doc_ids
                    assert "org-specs:docs/adrs/0001-onyx-spike.md" not in doc_ids
                    assert "fj-raw-token-secret-42" not in r_search.text
                    assert "ctrl-tok-1234" not in r_search.text

                    # Sandbox requesting operator-private -> 403
                    r_priv = client.post(
                        mcp_url,
                        headers=sandbox_headers,
                        json={
                            "jsonrpc": "2.0",
                            "id": 3,
                            "method": "tools/call",
                            "params": {
                                "name": "search_org_context",
                                "arguments": {
                                    "query": "Breakglass",
                                    "acl_scope": "operator-private",
                                },
                            },
                        },
                    )
                    assert r_priv.status_code == 403

                    # Sandbox fetching deleted or private doc -> 404
                    r_priv_doc = client.post(
                        mcp_url,
                        headers=sandbox_headers,
                        json={
                            "jsonrpc": "2.0",
                            "id": 4,
                            "method": "tools/call",
                            "params": {
                                "name": "get_context_doc",
                                "arguments": {
                                    "doc_id": "org-specs:private/ops-credentials.md",
                                },
                            },
                        },
                    )
                    assert r_priv_doc.status_code == 404

                    # Sandbox fetching updated public runbook -> 200 with new text
                    r_doc = client.post(
                        mcp_url,
                        headers=sandbox_headers,
                        json={
                            "jsonrpc": "2.0",
                            "id": 5,
                            "method": "tools/call",
                            "params": {
                                "name": "get_context_doc",
                                "arguments": {
                                    "source_id": "org-specs",
                                    "path": "docs/runbooks/cnpg-failover.md",
                                },
                            },
                        },
                    )
                    assert r_doc.status_code == 200
                    doc_body = json.loads(r_doc.json()["result"]["content"][0]["text"])
                    assert "pgvector HNSW readiness" in doc_body["content"]

                    # Operator can read operator-private doc, with all credentials scrubbed!
                    r_op_doc = client.post(
                        mcp_url,
                        headers={"Authorization": "Bearer op-root-tok"},
                        json={
                            "jsonrpc": "2.0",
                            "id": 6,
                            "method": "tools/call",
                            "params": {
                                "name": "get_context_doc",
                                "arguments": {
                                    "doc_id": "org-specs:private/ops-credentials.md",
                                },
                            },
                        },
                    )
                    assert r_op_doc.status_code == 200
                    assert "fj-raw-token-secret-42" not in r_op_doc.text
                    assert "ghp_998877665544" not in r_op_doc.text
                    assert "[REDACTED]" in r_op_doc.text
            finally:
                httpd.shutdown()
                httpd.server_close()
                introspector.close()

        # Sanity check direct store state too
        with SQLiteContextStore(sqlite_file, embedding_dimension=4) as check_store:
            assert (
                check_store.get_document(
                    "org-specs:docs/adrs/0001-onyx-spike.md",
                    acl=CallerACL.for_operator(),
                )
                is None
            )

        # CLI must fail closed if an upstream provider API key env var is present.
        rc = cli_main(
            ["index", "--config", str(sources_cfg)],
            env={**cli_env, "OPENAI_API_KEY": "sk-forbidden-key"},
        )
        assert rc == 2
        assert "forbidden" in capsys.readouterr().err.lower()
    finally:
        mock_srv.shutdown()
        mock_srv.server_close()


def test_e2e_cli_index_uses_v1_llm_embeddings_and_sortie_control_token(
    tmp_path: Path,
) -> None:
    repo = tmp_path / "repo"
    repo.mkdir()
    _git(repo, "init", "-b", "main")
    _write(repo / "README.md", "# Service Docs\n\nDeployment runbook.\n")
    _git(repo, "add", "-A")
    _git(repo, "commit", "-m", "init")

    sources_cfg = tmp_path / "sources.json"
    sources_cfg.write_text(
        json.dumps(
            {
                "sources": [
                    {
                        "id": "svc-docs",
                        "name": "Service Docs",
                        "repo_url": str(repo),
                        "branch": "main",
                    }
                ]
            }
        ),
        encoding="utf-8",
    )
    tok_file = tmp_path / "sortie-control-token"
    tok_file.write_text("ctrl-tok-embed-1234\n", encoding="utf-8")

    state = _MockBackendState()
    mock_srv, mock_url = _start_mock_cp_egress_and_sortie(
        state,
        sortie_control_token="ctrl-tok-embed-1234",
        require_embed_auth=True,
    )
    try:
        rc = cli_main(
            [
                "index",
                "--config",
                str(sources_cfg),
                "--egress-url",
                f"{mock_url}/v1/llm",
                "--embed-model",
                "local",
                "--embed-dim",
                "4",
            ],
            env={
                "ORG_CONTEXT_SQLITE_PATH": str(tmp_path / "idx.sqlite3"),
                "ORG_CONTEXT_WORKDIR": str(tmp_path / "repos"),
                "ORG_CONTEXT_SORTIE_CONTROL_TOKEN_FILE": str(tok_file),
            },
        )
        assert rc == 0
        assert len(state.embed_requests) == 1
        assert state.embed_requests[0]["model"] == "local"
        assert state.embed_headers[0]["authorization"] == "Bearer ctrl-tok-embed-1234"
        assert "x-sortie-worker-identity" not in state.embed_headers[0]
    finally:
        mock_srv.shutdown()
        mock_srv.server_close()


def test_e2e_cli_serve_starts_when_initial_index_fails_or_embeddings_unavailable(
    tmp_path: Path,
) -> None:
    repo = tmp_path / "repo"
    repo.mkdir()
    _git(repo, "init", "-b", "main")
    _write(repo / "guide.md", "# Guide\n\nFallback full text query phrase.\n")
    _git(repo, "add", "-A")
    _git(repo, "commit", "-m", "init")

    # 1. Serve with failing cp-egress embeddings must still index FTS and answer /readyz + MCP.
    sources_cfg = tmp_path / "sources-embed-down.json"
    sources_cfg.write_text(
        json.dumps(
            {
                "sources": [
                    {
                        "id": "svc-docs",
                        "name": "Service Docs",
                        "repo_url": str(repo),
                        "branch": "main",
                        "acl_scope": "public",
                    }
                ]
            }
        ),
        encoding="utf-8",
    )

    class _DownEmbedHandler(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
            return None

        def do_POST(self) -> None:  # noqa: N802
            raw = json.dumps({"error": "embeddings down"}).encode("utf-8")
            self.send_response(HTTPStatus.BAD_GATEWAY)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

    down_srv = ThreadingHTTPServer(("127.0.0.1", 0), _DownEmbedHandler)
    down_srv.daemon_threads = True
    threading.Thread(target=down_srv.serve_forever, daemon=True).start()
    down_url = f"http://{down_srv.server_address[0]}:{down_srv.server_address[1]}/v1/llm"

    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]

    serve_env = {
        "PATH": "/usr/bin:/bin:/usr/local/bin",
        "ORG_CONTEXT_SQLITE_PATH": str(tmp_path / "serve.sqlite3"),
        "ORG_CONTEXT_WORKDIR": str(tmp_path / "repos"),
        "ORG_CONTEXT_EGRESS_URL": down_url,
        "ORG_CONTEXT_EMBED_MODEL": "local",
        "ORG_CONTEXT_EMBED_DIM": "4",
        "ORG_CONTEXT_OPERATOR_TOKEN": "op-serve-tok",
    }
    proc = subprocess.Popen(
        [
            sys.executable,
            "-m",
            "org_context.cli",
            "serve",
            "--host=127.0.0.1",
            f"--port={port}",
            f"--index-config={sources_cfg}",
            "--index-interval=0",
        ],
        env={**serve_env, "PYTHONPATH": str(Path(__file__).resolve().parents[1] / "src")},
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
    )
    try:
        base = f"http://127.0.0.1:{port}"
        deadline = time.monotonic() + 15.0
        while True:
            try:
                r = httpx.get(f"{base}/readyz", timeout=1.0)
                if r.status_code == 200:
                    break
            except httpx.HTTPError:
                pass
            assert time.monotonic() < deadline, "org-context serve did not become ready"
            time.sleep(0.1)

        r_search = httpx.post(
            f"{base}/mcp/org-context",
            headers={"Authorization": "Bearer op-serve-tok"},
            json={
                "jsonrpc": "2.0",
                "id": 1,
                "method": "tools/call",
                "params": {
                    "name": "search_org_context",
                    "arguments": {"query": "Fallback full text"},
                },
            },
            timeout=5.0,
        )
        assert r_search.status_code == 200
        hits_payload = json.loads(r_search.json()["result"]["content"][0]["text"])
        assert [h["doc_id"] for h in hits_payload["hits"]] == ["svc-docs:guide.md"]
    finally:
        proc.terminate()
        proc.wait(timeout=10)
        if proc.stdout is not None:
            proc.stdout.close()
        down_srv.shutdown()
        down_srv.server_close()

    # 2. Serve must still bind /readyz even when initial git clone raises IndexerError.
    bad_cfg = tmp_path / "sources-bad-git.json"
    bad_cfg.write_text(
        json.dumps(
            {
                "sources": [
                    {
                        "id": "bad-git",
                        "name": "Bad Git",
                        "repo_url": "http://127.0.0.1:9/nonexistent.git",
                        "branch": "main",
                    }
                ]
            }
        ),
        encoding="utf-8",
    )
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port2 = sock.getsockname()[1]

    proc2 = subprocess.Popen(
        [
            sys.executable,
            "-m",
            "org_context.cli",
            "serve",
            "--host=127.0.0.1",
            f"--port={port2}",
            f"--index-config={bad_cfg}",
            "--index-interval=0",
            "--no-embed",
        ],
        env={
            "PATH": "/usr/bin:/bin:/usr/local/bin",
            "ORG_CONTEXT_SQLITE_PATH": str(tmp_path / "serve2.sqlite3"),
            "ORG_CONTEXT_WORKDIR": str(tmp_path / "repos2"),
            "PYTHONPATH": str(Path(__file__).resolve().parents[1] / "src"),
        },
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
    )
    try:
        base2 = f"http://127.0.0.1:{port2}"
        deadline = time.monotonic() + 15.0
        while True:
            try:
                r = httpx.get(f"{base2}/readyz", timeout=1.0)
                if r.status_code == 200:
                    break
            except httpx.HTTPError:
                pass
            assert (
                time.monotonic() < deadline
            ), "org-context serve did not recover from initial git error"
            time.sleep(0.1)
    finally:
        proc2.terminate()
        proc2.wait(timeout=10)
        if proc2.stdout is not None:
            proc2.stdout.close()
