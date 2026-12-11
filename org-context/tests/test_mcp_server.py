"""Tests for the permission-scoped org-context MCP JSON-RPC 2.0 server."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import httpx

from org_context import (
    MCP_PROTOCOL_VERSION,
    ChunkInput,
    ContextDocument,
    ContextSource,
    HashEmbedder,
    HybridSearcher,
    SQLiteContextStore,
)
from org_context.mcp_server import (
    AuthenticatorConfig,
    MCPServerConfig,
    OrgContextAuthenticator,
    OrgContextMCPServer,
    SortieIntrospector,
    authenticator_config_from_env,
)


def _seed_store(store: SQLiteContextStore, embedder: HashEmbedder) -> None:
    sources = [
        ContextSource(
            id="src-public",
            name="Public Specs",
            source_type="specs",
            uri="https://forgejo.internal/org/ortus-nova-specs.git",
            acl_scope="public",
            namespace="default",
        ),
        ContextSource(
            id="src-ws1",
            name="Workstream 1 Docs",
            source_type="docs",
            uri="https://forgejo.internal/org/ws1.git",
            acl_scope="workstream:ws-1",
            namespace="default",
        ),
        ContextSource(
            id="src-ws2",
            name="Workstream 2 Docs",
            source_type="docs",
            uri="https://forgejo.internal/org/ws2.git",
            acl_scope="workstream:ws-2",
            namespace="default",
        ),
        ContextSource(
            id="src-op",
            name="Operator Private Runbooks",
            source_type="runbook",
            uri="https://forgejo.internal/org/private-ops.git",
            acl_scope="operator-private",
            namespace="default",
        ),
    ]
    for src in sources:
        store.upsert_source(src)

    docs = [
        (
            "src-public:guide.md",
            "src-public",
            "guide.md",
            "CNPG Vector Guide",
            "public",
            "CNPG pgvector hybrid search setup and HNSW tuning.",
        ),
        (
            "src-ws1:ws1.md",
            "src-ws1",
            "ws1.md",
            "WS1 Architecture",
            "workstream:ws-1",
            "Workstream ws-1 CNPG pgvector migration plan and notes.",
        ),
        (
            "src-ws2:ws2.md",
            "src-ws2",
            "ws2.md",
            "WS2 Secret Plan",
            "workstream:ws-2",
            "Workstream ws-2 CNPG pgvector confidential roadmap.",
        ),
        (
            "src-op:breakglass.md",
            "src-op",
            "breakglass.md",
            "Breakglass Root Credentials",
            "operator-private",
            "Operator private CNPG pgvector breakglass ghp_1234567890abcdef and fj-secret-9999.",
        ),
    ]
    for doc_id, src_id, ext_id, title, acl, content in docs:
        store.upsert_document(
            ContextDocument(
                id=doc_id,
                source_id=src_id,
                external_id=ext_id,
                title=title,
                uri=f"https://forgejo.internal/org/{src_id}/src/branch/main/{ext_id}",
                content_hash=f"hash-{doc_id}",
                acl_scope=acl,
                namespace="default",
            )
        )
        store.upsert_chunks(
            doc_id,
            [
                ChunkInput(
                    chunk_index=0,
                    content=content,
                    embedding=embedder.embed_query(content),
                    metadata={"path": ext_id, "doc_type": "docs"},
                )
            ],
        )


def _make_server(
    *,
    sortie_handler: Any = None,
    operator_tokens: tuple[str, ...] = ("op-secret-tok",),
    trust_operator_proxy: bool = False,
    operator_proxy_secret: str | None = None,
    max_response_bytes: int = 64 << 10,
    max_request_bytes: int = 1 << 20,
    extra_secrets: tuple[str, ...] = ("fj-secret-9999",),
) -> tuple[SQLiteContextStore, OrgContextMCPServer]:
    embedder = HashEmbedder(dimension=16)
    store = SQLiteContextStore(":memory:", embedding_dimension=16)
    _seed_store(store, embedder)
    searcher = HybridSearcher(store, embedder=embedder)

    introspector = None
    if sortie_handler is not None:
        introspector = SortieIntrospector(
            "http://sortie.internal:7680",
            "sortie-ctrl-secret",
            transport=httpx.MockTransport(sortie_handler),
        )

    auth = OrgContextAuthenticator(
        AuthenticatorConfig(
            introspector=introspector,
            operator_tokens=operator_tokens,
            trust_operator_proxy=trust_operator_proxy,
            operator_proxy_secret=operator_proxy_secret,
        )
    )
    server = OrgContextMCPServer(
        store,
        searcher,
        authenticator=auth,
        config=MCPServerConfig(
            max_response_bytes=max_response_bytes,
            max_request_bytes=max_request_bytes,
            extra_secrets=extra_secrets,
        ),
    )
    return store, server


def _rpc(
    server: OrgContextMCPServer,
    method: str,
    params: dict[str, Any] | None = None,
    *,
    headers: dict[str, str] | None = None,
    rpc_id: Any = 1,
    http_method: str = "POST",
    path: str = "/mcp/org-context",
) -> tuple[int, dict[str, str], dict[str, Any]]:
    body_obj: dict[str, Any] = {"jsonrpc": "2.0", "method": method}
    if rpc_id is not None:
        body_obj["id"] = rpc_id
    if params is not None:
        body_obj["params"] = params
    status, resp_headers, raw = server.handle_http(
        http_method,
        path,
        headers or {},
        json.dumps(body_obj).encode("utf-8"),
    )
    parsed = json.loads(raw.decode("utf-8")) if raw else {}
    return status, resp_headers, parsed


def test_healthz_and_readyz_unauthenticated() -> None:
    store, server = _make_server()
    try:
        st, _, raw = server.handle_http("GET", "/healthz", {}, b"")
        assert st == 200
        assert json.loads(raw)["status"] == "ok"

        st, _, raw = server.handle_http("GET", "/readyz", {}, b"")
        assert st == 200
        assert json.loads(raw) == {"status": "ready", "backend": "sqlite"}
    finally:
        store.close()


def test_fail_closed_auth_and_http_verb_enforcement() -> None:
    def sortie_handler(request: httpx.Request) -> httpx.Response:
        assert request.headers["authorization"] == "Bearer sortie-ctrl-secret"
        tok = json.loads(request.content)["token"]
        if tok == "tok-ws1":
            return httpx.Response(
                200,
                json={
                    "job": "ONS-10",
                    "attempt": 1,
                    "flow": "mcp",
                    "workstream_id": "ws-1",
                    "allowed_mcp": ["org-context"],
                },
            )
        if tok == "tok-bad-flow":
            return httpx.Response(
                200,
                json={"job": "ONS-11", "attempt": 1, "flow": "stdio", "workstream_id": "ws-1"},
            )
        if tok == "tok-other-mcp":
            return httpx.Response(
                200,
                json={
                    "job": "ONS-12",
                    "attempt": 1,
                    "flow": "mcp",
                    "workstream_id": "ws-1",
                    "allowed_mcp": ["cluster-ro"],
                },
            )
        if tok == "tok-outage":
            return httpx.Response(503, text="sortie restarting")
        return httpx.Response(404)

    store, server = _make_server(sortie_handler=sortie_handler, operator_tokens=())
    try:
        # Missing auth -> 401
        st, hdrs, _ = _rpc(server, "tools/list")
        assert st == 401
        assert "Bearer" in hdrs["WWW-Authenticate"]

        # Duplicate Authorization headers -> 401
        st, _, _ = server.handle_http(
            "POST",
            "/mcp/org-context",
            [
                ("X-Sortie-Worker-Identity", "worker-a"),
                ("Authorization", "Bearer tok-ws1"),
                ("Authorization", "Bearer tok-ws1"),
            ],
            b'{"jsonrpc":"2.0","id":1,"method":"ping"}',
        )
        assert st == 401

        # Unknown job token -> 401
        st, _, _ = _rpc(
            server,
            "ping",
            headers={"X-Sortie-Worker-Identity": "worker-a", "Authorization": "Bearer expired"},
        )
        assert st == 401

        # Sortie outage -> 503 with Retry-After
        st, hdrs, _ = _rpc(
            server,
            "ping",
            headers={"X-Sortie-Worker-Identity": "worker-a", "Authorization": "Bearer tok-outage"},
        )
        assert st == 503
        assert hdrs["Retry-After"] == "1"

        # Disallowed flow -> 403
        st, _, _ = _rpc(
            server,
            "ping",
            headers={
                "X-Sortie-Worker-Identity": "worker-a",
                "Authorization": "Bearer tok-bad-flow",
            },
        )
        assert st == 403

        # Disallowed allowed_mcp -> 403
        st, _, _ = _rpc(
            server,
            "ping",
            headers={
                "X-Sortie-Worker-Identity": "worker-a",
                "Authorization": "Bearer tok-other-mcp",
            },
        )
        assert st == 403

        # Mutating HTTP verbs refused 403 even with valid auth; GET returns 405
        valid_hdrs = {"X-Sortie-Worker-Identity": "worker-a", "Authorization": "Bearer tok-ws1"}
        for verb in ("PUT", "PATCH", "DELETE"):
            st, _, body = _rpc(server, "tools/list", headers=valid_hdrs, http_method=verb)
            assert st == 403
            assert body["error"]["code"] == -32003
        st, hdrs, _ = _rpc(server, "tools/list", headers=valid_hdrs, http_method="GET")
        assert st == 405
        assert hdrs["Allow"] == "POST"
    finally:
        store.close()


def test_mcp_protocol_tools_list_and_sandbox_scope_isolation() -> None:
    def sortie_handler(request: httpx.Request) -> httpx.Response:
        tok = json.loads(request.content)["token"]
        if tok == "tok-ws1":
            return httpx.Response(
                200,
                json={
                    "job": "ONS-100",
                    "attempt": 2,
                    "flow": "mcp",
                    "workstream_id": "ws-1",
                    "allowed_mcp": ["org-context"],
                },
            )
        return httpx.Response(404)

    store, server = _make_server(sortie_handler=sortie_handler)
    # Include spoofed operator proxy headers alongside worker identity: must remain sandboxed!
    ws1_headers = {
        "X-Sortie-Worker-Identity": "sandbox-worker-1",
        "Authorization": "Bearer tok-ws1",
        "X-authentik-username": "evil-spoofed-admin",
        "X-authentik-groups": "operators,approvers",
    }
    try:
        st, _, init_resp = _rpc(server, "initialize", {}, headers=ws1_headers)
        assert st == 200
        assert init_resp["result"]["protocolVersion"] == MCP_PROTOCOL_VERSION
        assert init_resp["result"]["serverInfo"]["name"] == "org-context"

        st, _, notif_resp = _rpc(
            server,
            "notifications/initialized",
            None,
            headers=ws1_headers,
            rpc_id=None,
        )
        assert st == 202
        assert notif_resp == {}

        st, _, list_resp = _rpc(server, "tools/list", {}, headers=ws1_headers)
        assert st == 200
        tools = {t["name"]: t for t in list_resp["result"]["tools"]}
        assert set(tools) == {"search_org_context", "get_context_doc", "list_context_sources"}
        for tool in tools.values():
            assert tool["annotations"]["readOnlyHint"] is True
            assert tool["annotations"]["destructiveHint"] is False

        # list_context_sources returns strictly public + ws-1
        st, _, src_resp = _rpc(
            server,
            "tools/call",
            {"name": "list_context_sources", "arguments": {}},
            headers=ws1_headers,
        )
        assert st == 200
        src_payload = json.loads(src_resp["result"]["content"][0]["text"])
        assert {s["id"] for s in src_payload["sources"]} == {"src-public", "src-ws1"}

        # search_org_context returns strictly public + ws-1 (excludes ws-2 and operator-private)
        st, _, search_resp = _rpc(
            server,
            "tools/call",
            {"name": "search_org_context", "arguments": {"query": "CNPG pgvector"}},
            headers=ws1_headers,
        )
        assert st == 200
        search_payload = json.loads(search_resp["result"]["content"][0]["text"])
        hit_docs = {h["doc_id"] for h in search_payload["hits"]}
        assert hit_docs == {"src-public:guide.md", "src-ws1:ws1.md"}

        # Explicit operator-private or cross-workstream request is strictly denied (403)
        for bad_args in (
            {"query": "CNPG", "acl_scope": "operator-private"},
            {"query": "CNPG", "acl_scope": "workstream:ws-2"},
            {"query": "CNPG", "workstream_id": "ws-2"},
        ):
            st, _, denied = _rpc(
                server,
                "tools/call",
                {"name": "search_org_context", "arguments": bad_args},
                headers=ws1_headers,
            )
            assert st == 403
            assert denied["error"]["code"] == -32003

        # get_context_doc succeeds for ws-1 & public, fails closed for ws-2 & operator-private
        st, _, doc_ok = _rpc(
            server,
            "tools/call",
            {"name": "get_context_doc", "arguments": {"doc_id": "src-ws1:ws1.md"}},
            headers=ws1_headers,
        )
        assert st == 200
        doc_payload = json.loads(doc_ok["result"]["content"][0]["text"])
        assert doc_payload["acl_scope"] == "workstream:ws-1"
        assert doc_payload["title"] == "WS1 Architecture"

        for forbidden_doc in ("src-ws2:ws2.md", "src-op:breakglass.md"):
            st, _, doc_err = _rpc(
                server,
                "tools/call",
                {"name": "get_context_doc", "arguments": {"doc_id": forbidden_doc}},
                headers=ws1_headers,
            )
            assert st == 404
            assert doc_err["error"]["code"] == -32004
    finally:
        store.close()


def test_operator_token_and_proxy_auth_redact_secrets_and_bound_payloads(tmp_path: Path) -> None:
    store, server = _make_server(
        operator_tokens=("op-token-xyz",),
        trust_operator_proxy=True,
        operator_proxy_secret="proxy-shared-secret",
        max_response_bytes=1200,
        max_request_bytes=1024,
    )
    try:
        # Operator token can read operator-private, with secrets scrubbed and payload bounded.
        op_hdrs = {"Authorization": "Bearer op-token-xyz"}
        st, _, doc_resp = _rpc(
            server,
            "tools/call",
            {"name": "get_context_doc", "arguments": {"doc_id": "src-op:breakglass.md"}},
            headers=op_hdrs,
        )
        assert st == 200
        text = doc_resp["result"]["content"][0]["text"]
        assert len(text.encode("utf-8")) <= 1200
        assert "ghp_1234567890abcdef" not in text
        assert "fj-secret-9999" not in text

        # Tight byte budget strictly bounds oversized responses.
        _, tight_server = _make_server(
            operator_tokens=("op-token-xyz",),
            max_response_bytes=350,
            extra_secrets=("fj-secret-9999",),
        )
        try:
            st, _, tight_resp = _rpc(
                tight_server,
                "tools/call",
                {"name": "get_context_doc", "arguments": {"doc_id": "src-op:breakglass.md"}},
                headers=op_hdrs,
            )
            assert st == 200
            tight_text = tight_resp["result"]["content"][0]["text"]
            assert len(tight_text.encode("utf-8")) <= 350
            assert json.loads(tight_text)["truncated"] is True
            assert "ghp_1234567890abcdef" not in tight_text
            assert "fj-secret-9999" not in tight_text
        finally:
            tight_server._store.close()  # type: ignore[attr-defined]

        # Operator proxy auth requires secret + authorized group.
        st, _, _ = _rpc(
            server,
            "tools/call",
            {"name": "list_context_sources", "arguments": {}},
            headers={
                "X-authentik-username": "brian",
                "X-authentik-groups": "users",
                "X-Org-Context-Proxy-Secret": "proxy-shared-secret",
            },
        )
        assert st == 403

        st, _, ok_proxy = _rpc(
            server,
            "tools/call",
            {"name": "list_context_sources", "arguments": {}},
            headers={
                "X-authentik-username": "brian",
                "X-authentik-groups": "users|operators",
                "X-Org-Context-Proxy-Secret": "proxy-shared-secret",
            },
        )
        assert st == 200
        proxy_sources = json.loads(ok_proxy["result"]["content"][0]["text"])
        assert {s["id"] for s in proxy_sources["sources"]} == {"src-public", "src-op"}

        # Oversized request body rejected 413
        st, _, _ = server.handle_http(
            "POST",
            "/mcp/org-context",
            op_hdrs,
            b'{"jsonrpc":"2.0","id":1,"method":"ping","pad":"' + (b"a" * 2000) + b'"}',
        )
        assert st == 413

        # Batch JSON-RPC rejected -32600
        st, _, batch_raw = server.handle_http(
            "POST",
            "/mcp/org-context",
            op_hdrs,
            b'[{"jsonrpc":"2.0","id":1,"method":"ping"}]',
        )
        assert st == 200
        assert json.loads(batch_raw)["error"]["code"] == -32600

        # env file loading helper sanity check
        tok_file = tmp_path / "op.tok"
        tok_file.write_text("file-op-tok\n", encoding="utf-8")
        cfg = authenticator_config_from_env(
            {
                "ORG_CONTEXT_OPERATOR_TOKEN_FILE": str(tok_file),
                "ORG_CONTEXT_TRUST_OPERATOR_PROXY": "1",
            }
        )
        assert cfg.operator_tokens == ("file-op-tok",)
        assert cfg.trust_operator_proxy is True
    finally:
        store.close()
