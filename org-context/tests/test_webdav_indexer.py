"""Offline unit and integration tests for incremental WebDAV indexing & per-user MCP isolation."""

from __future__ import annotations

import hashlib
import json
import threading
import xml.sax.saxutils as xml_escape
from datetime import UTC, datetime
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

import pytest

from org_context import (
    ACLError,
    AuthenticatorConfig,
    CallerACL,
    ChunkInput,
    ContextDocument,
    ContextSource,
    HashEmbedder,
    HybridSearcher,
    IndexerConfigError,
    IndexerError,
    OrgContextAuthenticator,
    OrgContextMCPServer,
    PostgresContextStore,
    SortieGrant,
    SQLiteContextStore,
    WebDAVSpaceConfig,
    WebDAVSpaceIndexer,
    load_webdav_spaces_config,
)


class _FakeWebDAVServer:
    """In-memory RFC 4918 WebDAV server over localhost TCP for offline tests."""

    def __init__(self, expected_token: str) -> None:
        self.expected_token = expected_token
        self._lock = threading.Lock()
        self._files: dict[str, tuple[bytes, str]] = {}
        self._dirs: set[str] = {"/"}
        self._seq = 0
        self.requests: list[tuple[str, str]] = []
        self.inject_bad_href: str = ""

        dav = self

        class _Handler(BaseHTTPRequestHandler):
            def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
                return

            def _check_auth(self) -> bool:
                with dav._lock:
                    dav.requests.append((self.command, self.path))
                expected_hdr = f"Bearer {dav.expected_token}"
                if dav.expected_token and self.headers.get("Authorization") != expected_hdr:
                    self.send_response(HTTPStatus.UNAUTHORIZED)
                    self.send_header("Content-Length", "0")
                    self.end_headers()
                    return False
                return True

            def do_PROPFIND(self) -> None:  # noqa: N802
                if not self._check_auth():
                    return
                norm = "/" + self.path.split("?", 1)[0].strip("/")
                if norm == "":
                    norm = "/"
                with dav._lock:
                    is_dir = norm in dav._dirs
                    file_entry = dav._files.get(norm)
                    bad_href = dav.inject_bad_href
                    child_dirs: list[str] = []
                    child_files: list[tuple[str, bytes, str]] = []
                    if is_dir:
                        prefix = "/" if norm == "/" else norm + "/"
                        for d in sorted(dav._dirs):
                            if d != norm and d.startswith(prefix) and "/" not in d[len(prefix) :]:
                                child_dirs.append(d)
                        for p in sorted(dav._files):
                            if p.startswith(prefix) and "/" not in p[len(prefix) :]:
                                data, etag = dav._files[p]
                                child_files.append((p, data, etag))

                if not is_dir and file_entry is None:
                    self.send_response(HTTPStatus.NOT_FOUND)
                    self.send_header("Content-Length", "0")
                    self.end_headers()
                    return

                parts = ['<?xml version="1.0" encoding="utf-8"?><D:multistatus xmlns:D="DAV:">']
                if is_dir:
                    href = norm if norm.endswith("/") else norm + "/"
                    parts.append(
                        f"<D:response><D:href>{xml_escape.escape(href)}</D:href>"
                        "<D:propstat><D:prop><D:resourcetype><D:collection/></D:resourcetype>"
                        "</D:prop><D:status>HTTP/1.1 200 OK</D:status></D:propstat></D:response>"
                    )
                    ok_close = (
                        "</D:prop><D:status>HTTP/1.1 200 OK</D:status></D:propstat></D:response>"
                    )
                    for d in child_dirs:
                        parts.append(
                            f"<D:response><D:href>{xml_escape.escape(d + '/')}</D:href>"
                            "<D:propstat><D:prop><D:resourcetype><D:collection/></D:resourcetype>"
                            + ok_close
                        )
                    for p, data, etag in child_files:
                        parts.append(
                            f"<D:response><D:href>{xml_escape.escape(p)}</D:href>"
                            "<D:propstat><D:prop><D:resourcetype/>"
                            f"<D:getetag>{xml_escape.escape(etag)}</D:getetag>"
                            f"<D:getcontentlength>{len(data)}</D:getcontentlength>"
                            "<D:getlastmodified>Sat, 12 Dec 2026 21:00:00 GMT</D:getlastmodified>"
                            + ok_close
                        )
                    if bad_href:
                        parts.append(
                            f"<D:response><D:href>{xml_escape.escape(bad_href)}</D:href>"
                            "<D:propstat><D:prop><D:resourcetype/>"
                            '<D:getetag>"evil"</D:getetag>'
                            "<D:getcontentlength>10</D:getcontentlength>"
                            + ok_close
                        )
                else:
                    assert file_entry is not None
                    data, etag = file_entry
                    parts.append(
                        f"<D:response><D:href>{xml_escape.escape(norm)}</D:href>"
                        "<D:propstat><D:prop><D:resourcetype/>"
                        f"<D:getetag>{xml_escape.escape(etag)}</D:getetag>"
                        f"<D:getcontentlength>{len(data)}</D:getcontentlength>"
                        "</D:prop><D:status>HTTP/1.1 200 OK</D:status></D:propstat></D:response>"
                    )
                parts.append("</D:multistatus>")
                body = "".join(parts).encode("utf-8")
                self.send_response(HTTPStatus.MULTI_STATUS)
                self.send_header("Content-Type", "application/xml; charset=utf-8")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def do_GET(self) -> None:  # noqa: N802
                if not self._check_auth():
                    return
                norm = "/" + self.path.split("?", 1)[0].strip("/")
                with dav._lock:
                    entry = dav._files.get(norm)
                if entry is None:
                    self.send_response(HTTPStatus.NOT_FOUND)
                    self.send_header("Content-Length", "0")
                    self.end_headers()
                    return
                data, etag = entry
                self.send_response(HTTPStatus.OK)
                self.send_header("ETag", etag)
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

        self._server = ThreadingHTTPServer(("127.0.0.1", 0), _Handler)
        self._thread = threading.Thread(target=self._server.serve_forever, daemon=True)
        self._thread.start()

    @property
    def base_url(self) -> str:
        host, port = self._server.server_address
        return f"http://{host}:{port}"

    def seed(self, dav_path: str, text: str) -> str:
        norm = "/" + dav_path.strip("/")
        data = text.encode("utf-8")
        with self._lock:
            self._seq += 1
            digest = hashlib.sha256(data).hexdigest()[:8]
            etag = f'"v{self._seq}-{digest}"'
            parts = norm.strip("/").split("/")[:-1]
            cur = ""
            for seg in parts:
                cur += "/" + seg
                self._dirs.add(cur)
            self._files[norm] = (data, etag)
        return etag

    def delete(self, dav_path: str) -> None:
        norm = "/" + dav_path.strip("/")
        with self._lock:
            self._files.pop(norm, None)

    def reset_requests(self) -> None:
        with self._lock:
            self.requests.clear()

    def close(self) -> None:
        self._server.shutdown()
        self._server.server_close()
        self._thread.join(timeout=2.0)


def _rpc_call(
    mcp: OrgContextMCPServer,
    headers: dict[str, str],
    tool_name: str,
    arguments: dict[str, Any],
) -> tuple[int, dict[str, Any]]:
    body = json.dumps(
        {
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": {"name": tool_name, "arguments": arguments},
        }
    ).encode("utf-8")
    status, _resp_headers, resp_bytes = mcp.handle_http("POST", "/mcp/org-context", headers, body)
    parsed = json.loads(resp_bytes.decode("utf-8"))
    if "result" in parsed and "content" in parsed["result"]:
        inner = json.loads(parsed["result"]["content"][0]["text"])
        return status, inner
    return status, parsed


def test_webdav_space_config_validation_fails_closed(tmp_path: Path) -> None:
    # Must declare owner_principal or allowed_groups.
    with pytest.raises(IndexerConfigError, match="owner_principal"):
        WebDAVSpaceConfig(space_id="orphan", webdav_url="http://127.0.0.1:8080/dav/spaces/orphan")

    # Embedded URL credentials rejected.
    with pytest.raises(IndexerConfigError, match="credentials"):
        WebDAVSpaceConfig(
            space_id="brian",
            webdav_url="http://user:pass@127.0.0.1:8080/dav/spaces/brian",
            owner_principal="user:brian",
        )

    # Traversal subpath rejected.
    with pytest.raises(IndexerConfigError):
        WebDAVSpaceConfig(
            space_id="brian",
            webdav_url="http://127.0.0.1:8080/dav/spaces/brian",
            owner_principal="user:brian",
            subpath="../alice",
        )

    cfg_path = tmp_path / "spaces.json"
    cfg_path.write_text(
        json.dumps(
            {
                "spaces": [
                    {
                        "space_id": "alice",
                        "webdav_url": "http://127.0.0.1:8080/dav/spaces/alice",
                        "owner_principal": "user:alice",
                    },
                    {
                        "space_id": "team-eng",
                        "webdav_url": "http://127.0.0.1:8080/dav/spaces/team-eng",
                        "allowed_groups": ["engineering"],
                    },
                ]
            }
        ),
        encoding="utf-8",
    )
    loaded = load_webdav_spaces_config(cfg_path)
    assert [s.space_id for s in loaded] == ["alice", "team-eng"]
    assert loaded[0].owner_principal == "user:alice"
    assert loaded[1].allowed_groups == ("engineering",)


def test_incremental_webdav_indexing_etag_skip_reuse_and_pruning() -> None:
    token = "webdav-indexer-ro-token-secret"
    dav = _FakeWebDAVServer(expected_token=token)
    try:
        dav.seed(
            "/dav/spaces/alice/notes.md",
            "# Alpha Notes\n\nQuantum roadmap details.\n\n## Second\n\nStable section.",
        )
        dav.seed("/dav/spaces/alice/temp.md", "# Temporary\n\nWill be deleted.")

        embedder = HashEmbedder(dimension=16)
        space = WebDAVSpaceConfig(
            space_id="alice",
            webdav_url=f"{dav.base_url}/dav/spaces/alice",
            owner_principal="user:alice",
        )

        with (
            SQLiteContextStore(":memory:", embedding_dimension=16) as store,
            WebDAVSpaceIndexer(
                store, embedder=embedder, env={"ORG_CONTEXT_WEBDAV_TOKEN": token}
            ) as indexer,
        ):
            # Pass 1: initial index.
            stats1 = indexer.index_space(space)
            assert stats1.documents_indexed == 2
            assert stats1.documents_skipped == 0
            assert stats1.chunks_embedded >= 2

            # Pass 2: unchanged ETags -> skipped without ANY GET request!
            dav.reset_requests()
            stats2 = indexer.index_space(space)
            assert stats2.documents_indexed == 0
            assert stats2.documents_skipped == 2
            assert not any(method == "GET" for method, _ in dav.requests)

            # Pass 3: modify one section of notes.md and delete temp.md.
            dav.seed(
                "/dav/spaces/alice/notes.md",
                "# Alpha Notes\n\nUpdated roadmap details.\n\n## Second\n\nStable section.",
            )
            dav.delete("/dav/spaces/alice/temp.md")
            stats3 = indexer.index_space(space)
            assert stats3.documents_indexed == 1
            assert stats3.documents_deleted == 1
            assert stats3.chunks_reused >= 1
            assert stats3.chunks_embedded >= 1

            # Verify token never leaked into stored source/document metadata.
            alice_acl = CallerACL.for_user("user:alice")
            docs = store.list_documents(acl=alice_acl, source_id="space:alice")
            assert [d.external_id for d in docs] == ["notes.md"]
            assert token not in json.dumps(docs[0].metadata)
            assert docs[0].space_id == "alice"
            assert docs[0].owner_principal == "user:alice"
            assert docs[0].allowed_groups == ()
    finally:
        dav.close()


def test_webdav_indexer_refuses_adversarial_traversal_href() -> None:
    dav = _FakeWebDAVServer(expected_token="tok")
    try:
        dav.seed("/dav/spaces/alice/ok.md", "# OK\nvalid content")
        dav.inject_bad_href = "/dav/spaces/brian/private.md"

        space = WebDAVSpaceConfig(
            space_id="alice",
            webdav_url=f"{dav.base_url}/dav/spaces/alice",
            owner_principal="user:alice",
        )
        with (
            SQLiteContextStore(":memory:", embedding_dimension=8) as store,
            WebDAVSpaceIndexer(store, env={"ORG_CONTEXT_WEBDAV_TOKEN": "tok"}) as indexer,
            pytest.raises(IndexerError, match="escapes bound space scope"),
        ):
            indexer.index_space(space)
    finally:
        dav.close()


def test_scenario_cross_user_org_context_mcp_isolation_and_team_spaces() -> None:
    """Verify OpenCloud spaces index incrementally with strict per-user ACL isolation."""
    dav_token = "indexer-only-webdav-secret-999"
    dav = _FakeWebDAVServer(expected_token=dav_token)
    try:
        # Both Brian and Alice have notes mentioning the same search keyword "nebula".
        dav.seed(
            "/dav/spaces/brian/ortus-nova/private.md",
            "# Brian Private Notes\n\nProject nebula secret journal owned strictly by Brian.",
        )
        dav.seed(
            "/dav/spaces/alice/journal.md",
            "# Alice Personal Notes\n\nProject nebula personal checklist owned by Alice.",
        )
        dav.seed(
            "/dav/spaces/team-eng/architecture.md",
            "# Team Engineering Architecture\n\nProject nebula shared engineering design doc.",
        )
        dav.seed(
            "/dav/spaces/team-finance/budget.md",
            "# Team Finance Budget\n\nProject nebula confidential payroll and finance numbers.",
        )

        spaces = [
            WebDAVSpaceConfig(
                space_id="brian",
                webdav_url=f"{dav.base_url}/dav/spaces/brian",
                owner_principal="user:brian",
            ),
            WebDAVSpaceConfig(
                space_id="alice",
                webdav_url=f"{dav.base_url}/dav/spaces/alice",
                owner_principal="user:alice",
            ),
            WebDAVSpaceConfig(
                space_id="team-eng",
                webdav_url=f"{dav.base_url}/dav/spaces/team-eng",
                allowed_groups=("engineering",),
            ),
            WebDAVSpaceConfig(
                space_id="team-finance",
                webdav_url=f"{dav.base_url}/dav/spaces/team-finance",
                allowed_groups=("finance",),
            ),
        ]

        embedder = HashEmbedder(dimension=32)
        grants: dict[str, SortieGrant] = {
            "tok-alice-session": SortieGrant(
                job="sess-alice-1",
                attempt=1,
                flow="mcp",
                workstream_id="ws-alice",
                allowed_mcp=("org-context",),
                principal="user:alice",
                groups=("engineering",),
            ),
            "tok-brian-session": SortieGrant(
                job="sess-brian-1",
                attempt=1,
                flow="mcp",
                workstream_id="ws-brian",
                allowed_mcp=("org-context",),
                principal="user:brian",
                groups=("finance",),
            ),
            "tok-ci-worker": SortieGrant(
                job="ci-job-1",
                attempt=1,
                flow="mcp",
                workstream_id="ws-ci",
                allowed_mcp=("org-context",),
            ),
        }

        with (
            SQLiteContextStore(":memory:", embedding_dimension=32) as store,
            WebDAVSpaceIndexer(
                store,
                embedder=embedder,
                env={"ORG_CONTEXT_WEBDAV_TOKEN": dav_token},
            ) as indexer,
        ):
            report = indexer.index_all(spaces)
            assert report.as_dict()["totals"]["documents_indexed"] == 4

            # Also seed a public org doc to confirm public context remains searchable.
            store.upsert_source(
                ContextSource(
                    id="org-docs",
                    name="Org Docs",
                    source_type="docs",
                    acl_scope="public",
                )
            )
            store.upsert_document(
                ContextDocument(
                    id="org-docs::nebula.md",
                    source_id="org-docs",
                    external_id="nebula.md",
                    title="Public Nebula Guide",
                    acl_scope="public",
                )
            )
            searcher = HybridSearcher(store, embedder=embedder)
            searcher.index_document_chunks(
                "org-docs::nebula.md",
                [],
            )

            auth = OrgContextAuthenticator(
                AuthenticatorConfig(
                    introspect_fn=lambda tok: grants.get(tok),
                    trust_operator_proxy=True,
                    trust_user_proxy=True,
                    operator_proxy_groups=("operators", "approvers"),
                )
            )
            mcp = OrgContextMCPServer(store, searcher, authenticator=auth)

            # 1. user:alice (interactive session token, groups=["engineering"]) searches "nebula".
            alice_headers = {
                "X-Sortie-Worker-Identity": "worker-1",
                "Authorization": "Bearer tok-alice-session",
            }
            st, payload = _rpc_call(
                mcp, alice_headers, "search_org_context", {"query": "nebula", "limit": 20}
            )
            assert st == 200
            hit_spaces = {h["space_id"] for h in payload["hits"]}
            assert hit_spaces == {"alice", "team-eng"}
            assert "brian" not in hit_spaces
            assert "team-finance" not in hit_spaces
            assert dav_token not in json.dumps(payload)

            # 2. user:alice cannot filter to space_id="brian" or fetch Brian's doc directly.
            st_sp, payload_sp = _rpc_call(
                mcp, alice_headers, "search_org_context", {"query": "nebula", "space_id": "brian"}
            )
            assert st_sp == 200
            assert payload_sp["hits"] == []

            st_doc, _ = _rpc_call(
                mcp,
                alice_headers,
                "get_context_doc",
                {"doc_id": "space:brian::ortus-nova/private.md"},
            )
            assert st_doc == 404

            # 3. user:alice cannot spoof principal or groups in tool arguments.
            st_spoof, _ = _rpc_call(
                mcp,
                alice_headers,
                "search_org_context",
                {"query": "nebula", "principal": "user:brian"},
            )
            assert st_spoof == 403

            st_spoof_grp, _ = _rpc_call(
                mcp,
                alice_headers,
                "search_org_context",
                {"query": "nebula", "groups": ["finance"]},
            )
            assert st_spoof_grp == 403

            # 4. user:alice via Authentik user_proxy headers gets identical strict isolation.
            alice_proxy_headers = {
                "X-authentik-username": "alice",
                "X-authentik-groups": "engineering",
            }
            st_px, payload_px = _rpc_call(
                mcp, alice_proxy_headers, "search_org_context", {"query": "nebula", "limit": 20}
            )
            assert st_px == 200
            assert {h["space_id"] for h in payload_px["hits"]} == {"alice", "team-eng"}

            # 5. user:brian (groups=["finance"]) sees brian + team-finance only.
            brian_headers = {
                "X-Sortie-Worker-Identity": "worker-2",
                "Authorization": "Bearer tok-brian-session",
            }
            st_b, payload_b = _rpc_call(
                mcp, brian_headers, "search_org_context", {"query": "nebula", "limit": 20}
            )
            assert st_b == 200
            assert {h["space_id"] for h in payload_b["hits"]} == {"brian", "team-finance"}

            # 6. Operator proxy (carol in operators) STILL sees zero chunks from private spaces.
            op_headers = {
                "X-authentik-username": "carol",
                "X-authentik-groups": "operators",
            }
            st_op, payload_op = _rpc_call(
                mcp, op_headers, "search_org_context", {"query": "nebula", "limit": 20}
            )
            assert st_op == 200
            assert payload_op["hits"] == []

            # 7. Autonomous CI worker with no user principal/groups sees ZERO space chunks.
            ci_headers = {
                "X-Sortie-Worker-Identity": "worker-ci",
                "Authorization": "Bearer tok-ci-worker",
            }
            st_ci, payload_ci = _rpc_call(
                mcp, ci_headers, "search_org_context", {"query": "nebula", "limit": 20}
            )
            assert st_ci == 200
            assert payload_ci["hits"] == []

            # 8. Group revocation + simultaneous file deletion:
            # removing "engineering" from team-eng and deleting a doc must revoke
            # access immediately, prune the deleted doc, and avoid re-downloading
            # unchanged docs.
            dav.seed(
                "/dav/spaces/team-eng/ephemeral.md",
                "# Ephemeral\n\nProject nebula temporary engineering memo.",
            )
            indexer.index_space(spaces[2])
            dav.delete("/dav/spaces/team-eng/ephemeral.md")
            dav.reset_requests()
            revoked_team = WebDAVSpaceConfig(
                space_id="team-eng",
                webdav_url=f"{dav.base_url}/dav/spaces/team-eng",
                allowed_groups=("eng-leads",),
            )
            rev_stats = indexer.index_space(revoked_team)
            assert rev_stats.documents_acl_updated == 2
            assert rev_stats.documents_deleted == 1
            assert rev_stats.documents_skipped == 1
            assert not any(method == "GET" for method, _ in dav.requests)
            st_after, payload_after = _rpc_call(
                mcp, alice_headers, "search_org_context", {"query": "nebula", "limit": 20}
            )
            assert st_after == 200
            assert {h["space_id"] for h in payload_after["hits"]} == {"alice"}

            # 9. Explicit non-space scope narrowing excludes Space records, and
            # conflicting non-space acl_scope + space_id is rejected fail-closed.
            searcher.index_document_chunks(
                "org-docs::nebula.md",
                [
                    ChunkInput(
                        id="org-docs::nebula.md::chunk-0",
                        chunk_index=0,
                        content="Project nebula public company architecture handbook.",
                    )
                ],
            )
            st_pub, payload_pub = _rpc_call(
                mcp,
                alice_headers,
                "search_org_context",
                {"query": "nebula", "acl_scope": "public", "limit": 20},
            )
            assert st_pub == 200
            assert len(payload_pub["hits"]) == 1
            assert payload_pub["hits"][0]["space_id"] == ""
            assert payload_pub["hits"][0]["acl_scope"] == "public"

            st_conflict, payload_conflict = _rpc_call(
                mcp,
                alice_headers,
                "search_org_context",
                {"query": "nebula", "acl_scope": "public", "space_id": "alice"},
            )
            assert st_conflict == 200
            assert payload_conflict["error"]["code"] == -32602
            assert "conflicting" in payload_conflict["error"]["message"]
    finally:
        dav.close()


def test_postgres_space_acl_sql_parameters_and_defense_in_depth() -> None:
    now = datetime.now(UTC)

    class _FakeCursor:
        def __init__(self, conn: Any) -> None:
            self._conn = conn
            self._rows: list[tuple[Any, ...]] = []

        def __enter__(self) -> Any:
            return self

        def __exit__(self, *args: Any) -> None:
            return None

        def execute(self, sql: str, params: tuple[Any, ...] | None = None) -> None:
            self._conn.queries.append((sql, params))
            self._rows = self._conn.queued.pop(0) if self._conn.queued else []

        def fetchall(self) -> list[tuple[Any, ...]]:
            return list(self._rows)

    class _FakeConn:
        def __init__(self, queued: list[list[tuple[Any, ...]]]) -> None:
            self.queued = list(queued)
            self.queries: list[tuple[str, tuple[Any, ...] | None]] = []

        def cursor(self) -> _FakeCursor:
            return _FakeCursor(self)

        def rollback(self) -> None:
            return None

        def close(self) -> None:
            return None

    alice_row = (
        "space:alice::notes.md::chunk-0",
        "space:alice::notes.md",
        "space:alice",
        0,
        "Alice nebula note",
        3,
        "space:alice",
        "files",
        "[1,0,0]",
        {},
        now,
        now,
        "alice",
        "user:alice",
        [],
        "Notes",
        "files://alice/notes.md",
        0.92,
    )
    leaked_brian_row = (
        "space:brian::secret.md::chunk-0",
        "space:brian::secret.md",
        "space:brian",
        0,
        "Brian private secret",
        3,
        "space:brian",
        "files",
        "[1,0,0]",
        {},
        now,
        now,
        "brian",
        "user:brian",
        [],
        "Secret",
        "files://brian/secret.md",
        0.99,
    )

    conn = _FakeConn(queued=[[alice_row], [alice_row], [leaked_brian_row]])
    with PostgresContextStore(
        "postgresql://cnpg-rw:5432/orgctx",
        embedding_dimension=3,
        auto_migrate=False,
        connect_fn=lambda _url: conn,
    ) as store:
        alice_acl = CallerACL.for_user("user:alice", groups=("engineering",))
        vec_hits = store.vector_search([1.0, 0.0, 0.0], acl=alice_acl, limit=5)
        assert len(vec_hits) == 1
        assert vec_hits[0].chunk.space_id == "alice"
        assert vec_hits[0].chunk.owner_principal == "user:alice"

        vec_sql, vec_params = conn.queries[0]
        assert "c.owner_principal = %s" in vec_sql
        assert "c.allowed_groups && %s::text[]" in vec_sql
        assert "user:alice" in vec_params
        assert ["engineering"] in vec_params

        fts_hits = store.fts_search("nebula", acl=alice_acl, limit=5)
        assert len(fts_hits) == 1
        fts_sql, fts_params = conn.queries[1]
        assert "c.owner_principal = %s" in fts_sql
        assert "c.allowed_groups && %s::text[]" in fts_sql
        assert "user:alice" in fts_params

        # Defense-in-depth raises ACLError if DB ever returned another user's private space row.
        with pytest.raises(ACLError, match="Defense-in-depth ACL violation"):
            store.vector_search([1.0, 0.0, 0.0], acl=alice_acl, limit=5)
