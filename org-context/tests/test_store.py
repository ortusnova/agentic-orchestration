"""Tests for CNPG PostgreSQL store queries and SQLite + cosine-vector fallback."""

from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest

from org_context import (
    ENV_DATABASE_URL,
    ENV_SQLITE_PATH,
    ACLError,
    ACLValidationError,
    CallerACL,
    ChunkInput,
    ContextDocument,
    ContextSource,
    PostgresContextStore,
    SQLiteContextStore,
    cosine_similarity,
    format_pgvector,
    open_store,
    parse_pgvector,
    validate_embedding,
)


class _RecordingCursor:
    def __init__(self, conn: _RecordingPgConn) -> None:
        self._conn = conn
        self._rows: list[tuple[Any, ...]] = []
        self.rowcount = 0

    def __enter__(self) -> _RecordingCursor:
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        return None

    def execute(self, sql: str, params: tuple[Any, ...] | None = None) -> None:
        self._conn.queries.append((" ".join(sql.split()), params))
        if self._conn.queued_rows:
            self._rows = self._conn.queued_rows.pop(0)
        else:
            self._rows = []
        self.rowcount = len(self._rows)

    def fetchall(self) -> list[tuple[Any, ...]]:
        return list(self._rows)

    def fetchone(self) -> tuple[Any, ...] | None:
        return self._rows[0] if self._rows else None


class _RecordingPgConn:
    def __init__(self, queued_rows: list[list[tuple[Any, ...]]] | None = None) -> None:
        self.queries: list[tuple[str, tuple[Any, ...] | None]] = []
        self.queued_rows = list(queued_rows or [])
        self.commits = 0
        self.rollbacks = 0
        self.closed = False

    def cursor(self) -> _RecordingCursor:
        return _RecordingCursor(self)

    def commit(self) -> None:
        self.commits += 1

    def rollback(self) -> None:
        self.rollbacks += 1

    def close(self) -> None:
        self.closed = True


def test_open_store_falls_back_to_sqlite_when_database_url_unset(tmp_path: Path) -> None:
    with open_store(env={}) as store:
        assert isinstance(store, SQLiteContextStore)
        assert store.backend_name == "sqlite"
        assert store.applied_migrations() == ["001", "002"]

    db_file = tmp_path / "org_ctx.sqlite3"
    with open_store(env={ENV_SQLITE_PATH: str(db_file)}) as store:
        assert isinstance(store, SQLiteContextStore)
        store.upsert_source(
            ContextSource(id="src-1", name="Docs", source_type="docs", acl_scope="public")
        )

    # Reopen via sqlite:// URI and confirm persistence.
    with open_store(database_url=f"sqlite:///{db_file}") as reopened:
        assert isinstance(reopened, SQLiteContextStore)
        got = reopened.get_source("src-1", acl=CallerACL.for_public())
        assert got is not None
        assert got.name == "Docs"


def test_open_store_selects_postgres_when_database_url_set() -> None:
    seen_urls: list[str] = []
    fake_conn = _RecordingPgConn()

    def fake_connect(url: str) -> _RecordingPgConn:
        seen_urls.append(url)
        return fake_conn

    with open_store(
        env={ENV_DATABASE_URL: "postgresql://user@cnpg:5432/orgctx"},
        auto_migrate=False,
        connect_fn=fake_connect,
    ) as store:
        assert isinstance(store, PostgresContextStore)
        assert store.backend_name == "postgres"
        assert seen_urls == ["postgresql://user@cnpg:5432/orgctx"]


def test_open_store_rejects_unsupported_scheme() -> None:
    with pytest.raises(ValueError, match="Unsupported database URL scheme"):
        open_store(database_url="mysql://host/db")


def test_vector_helpers_and_cosine_similarity() -> None:
    vec = validate_embedding([1, 0.5, -0.25], expected_dimension=3)
    assert vec == (1.0, 0.5, -0.25)

    literal = format_pgvector(vec)
    assert literal == "[1,0.5,-0.25]"
    assert parse_pgvector(literal) == vec
    assert parse_pgvector(None) is None

    assert cosine_similarity([1.0, 0.0], [1.0, 0.0]) == pytest.approx(1.0)
    assert cosine_similarity([1.0, 0.0], [0.0, 1.0]) == pytest.approx(0.0)
    assert cosine_similarity([1.0, 0.0], [-1.0, 0.0]) == pytest.approx(-1.0)
    assert cosine_similarity([0.0, 0.0], [1.0, 0.0]) == 0.0

    with pytest.raises(ValueError, match="mismatch"):
        cosine_similarity([1.0, 0.0], [1.0])
    with pytest.raises(ValueError, match="finite"):
        validate_embedding([1.0, float("nan")])
    with pytest.raises(ValueError, match="numeric"):
        validate_embedding([True, 1.0])
    with pytest.raises(ValueError, match="mismatch"):
        validate_embedding([1.0, 2.0], expected_dimension=3)


def test_sqlite_crud_acl_inheritance_cascade_delete_and_fts_sync() -> None:
    with SQLiteContextStore(":memory:", embedding_dimension=3) as store:
        src = store.upsert_source(
            ContextSource(
                id="src-eng",
                name="Engineering Runbooks",
                source_type="runbook",
                uri="git://repo/runbooks",
                acl_scope="workstream:ws-1",
                namespace="platform",
                metadata={"team": "infra"},
            )
        )
        assert src.acl_scope == "workstream:ws-1"
        assert src.namespace == "platform"
        assert src.metadata == {"team": "infra"}

        doc = store.upsert_document(
            ContextDocument(
                id="doc-1",
                source_id="src-eng",
                external_id="cnpg-failover.md",
                title="CNPG Failover Runbook",
                uri="git://repo/runbooks/cnpg-failover.md",
                content_hash="abc123",
                acl_scope="workstream:ws-1",
                namespace="platform",
            )
        )
        assert doc.title == "CNPG Failover Runbook"

        # Chunks without explicit acl_scope/namespace inherit parent document's ACL & namespace.
        chunks = store.upsert_chunks(
            "doc-1",
            [
                ChunkInput(
                    chunk_index=0,
                    content="Promote standby CNPG PostgreSQL instance during primary outage.",
                    embedding=[1.0, 0.0, 0.0],
                    token_count=10,
                ),
                ChunkInput(
                    chunk_index=1,
                    content="Verify pgvector HNSW index health after switchover.",
                    embedding=[0.0, 1.0, 0.0],
                    token_count=9,
                ),
            ],
        )
        assert len(chunks) == 2
        assert all(c.acl_scope == "workstream:ws-1" for c in chunks)
        assert all(c.namespace == "platform" for c in chunks)
        assert chunks[0].id == "doc-1::chunk-0"

        ws1_acl = CallerACL.for_workstream("ws-1")
        ws2_acl = CallerACL.for_workstream("ws-2")

        assert store.get_document("doc-1", acl=ws1_acl) is not None
        assert store.get_document("doc-1", acl=ws2_acl) is None
        assert store.get_chunk("doc-1::chunk-0", acl=ws1_acl) is not None
        assert store.get_chunk("doc-1::chunk-0", acl=ws2_acl) is None

        # FTS handles punctuation and stemming cleanly without FTS5 syntax errors.
        fts_hits = store.fts_search("promoting (CNPG) standby: outage!", acl=ws1_acl)
        assert len(fts_hits) == 1
        assert fts_hits[0].chunk.id == "doc-1::chunk-0"
        assert fts_hits[0].score > 0.0

        # Updating chunk content updates FTS index via trigger.
        store.upsert_chunks(
            "doc-1",
            [
                ChunkInput(
                    chunk_index=0,
                    content="Execute etcd snapshot restore procedure.",
                    embedding=[1.0, 0.0, 0.0],
                )
            ],
        )
        assert store.fts_search("standby outage", acl=ws1_acl) == []
        assert len(store.fts_search("etcd snapshot", acl=ws1_acl)) == 1

        # Unauthorized caller cannot delete document.
        assert store.delete_document("doc-1", acl=ws2_acl) is False
        assert store.get_document("doc-1", acl=ws1_acl) is not None

        # Authorized delete cascades to chunks AND removes FTS entries.
        assert store.delete_document("doc-1", acl=ws1_acl) is True
        assert store.get_chunk("doc-1::chunk-0", acl=ws1_acl) is None
        assert store.fts_search("etcd snapshot", acl=ws1_acl) == []
        assert store.vector_search([1.0, 0.0, 0.0], acl=ws1_acl) == []


def test_sqlite_upsert_chunks_rolls_back_atomically_on_bad_chunk() -> None:
    with SQLiteContextStore(":memory:", embedding_dimension=2) as store:
        store.upsert_source(
            ContextSource(id="s1", name="S1", source_type="docs", acl_scope="public")
        )
        store.upsert_document(
            ContextDocument(id="d1", source_id="s1", external_id="a.md", acl_scope="public")
        )
        with pytest.raises(ValueError, match="dimension mismatch"):
            store.upsert_chunks(
                "d1",
                [
                    ChunkInput(chunk_index=0, content="good chunk", embedding=[1.0, 0.0]),
                    ChunkInput(chunk_index=1, content="bad chunk", embedding=[1.0, 2.0, 3.0]),
                ],
            )
        # First chunk must not be persisted because the batch transaction rolled back.
        assert store.get_chunk("d1::chunk-0", acl=CallerACL.for_public()) is None


def test_sqlite_rejects_invalid_acl_on_write() -> None:
    with SQLiteContextStore(":memory:") as store, pytest.raises(ACLValidationError):
        store.upsert_source(
            ContextSource(id="s1", name="Bad", source_type="docs", acl_scope="workstream:")
        )


def test_postgres_vector_and_fts_queries_enforce_acl_and_parameters() -> None:
    now = datetime.now(UTC)
    vec_row = (
        "c1",
        "d1",
        "s1",
        0,
        "pgvector cosine match",
        4,
        "workstream:ws-1",
        "eng",
        "[1,0,0]",
        {"k": "v"},
        now,
        now,
        "Doc Title",
        "https://docs/d1",
        0.95,
    )
    fts_row = (
        "c2",
        "d2",
        "s1",
        0,
        "tsvector full text match",
        5,
        "public",
        "eng",
        "[0,1,0]",
        {},
        now,
        now,
        "Public Doc",
        "https://docs/d2",
        0.72,
    )
    fake_conn = _RecordingPgConn(queued_rows=[[vec_row], [fts_row]])

    with PostgresContextStore(
        "postgresql://cnpg-rw:5432/orgctx",
        embedding_dimension=3,
        auto_migrate=False,
        connect_fn=lambda _url: fake_conn,
    ) as store:
        acl = CallerACL.for_workstream("ws-1", namespaces=("eng",))
        vec_hits = store.vector_search([1.0, 0.0, 0.0], acl=acl, limit=5, source_ids=["s1"])
        assert len(vec_hits) == 1
        assert vec_hits[0].chunk.id == "c1"
        assert vec_hits[0].chunk.embedding == (1.0, 0.0, 0.0)
        assert vec_hits[0].score == pytest.approx(0.95)
        assert vec_hits[0].rank == 1

        vec_sql, vec_params = fake_conn.queries[0]
        assert "c.embedding <=> %s::vector" in vec_sql
        assert "c.acl_scope = ANY(%s)" in vec_sql
        assert "c.namespace = ANY(%s)" in vec_sql
        assert "c.source_id = ANY(%s)" in vec_sql
        assert vec_params == (
            "[1,0,0]",
            ["public", "workstream:ws-1"],
            ["eng"],
            ["s1"],
            "[1,0,0]",
            5,
        )

        fts_hits = store.fts_search("tsvector match", acl=acl, limit=5)
        assert len(fts_hits) == 1
        assert fts_hits[0].chunk.id == "c2"
        assert fts_hits[0].score == pytest.approx(0.72)

        fts_sql, fts_params = fake_conn.queries[1]
        assert "websearch_to_tsquery('english', %s)" in fts_sql
        assert "ts_rank_cd(c.content_tsv, q.tsq)" in fts_sql
        assert "c.acl_scope = ANY(%s)" in fts_sql
        assert "c.namespace = ANY(%s)" in fts_sql
        assert fts_params == ("tsvector match", ["public", "workstream:ws-1"], ["eng"], 5)


def test_postgres_defense_in_depth_raises_if_driver_returns_out_of_scope_row() -> None:
    now = datetime.now(UTC)
    leaked_row = (
        "c-secret",
        "d-secret",
        "s-secret",
        0,
        "operator private credentials runbook",
        5,
        "operator-private",
        "default",
        "[1,0,0]",
        {},
        now,
        now,
        "Private",
        "",
        0.99,
    )
    fake_conn = _RecordingPgConn(queued_rows=[[leaked_row]])

    with (
        PostgresContextStore(
            "postgresql://cnpg-rw:5432/orgctx",
            embedding_dimension=3,
            auto_migrate=False,
            connect_fn=lambda _url: fake_conn,
        ) as store,
        pytest.raises(ACLError, match="Defense-in-depth ACL violation"),
    ):
        store.vector_search([1.0, 0.0, 0.0], acl=CallerACL.for_workstream("ws-1"))


def test_postgres_rolls_back_failed_statement_to_avoid_aborted_transaction() -> None:
    class _FailingCursor(_RecordingCursor):
        def execute(self, sql: str, params: tuple[Any, ...] | None = None) -> None:
            super().execute(sql, params)
            raise RuntimeError("simulated foreign key violation")

    class _FailingPgConn(_RecordingPgConn):
        def cursor(self) -> _RecordingCursor:
            return _FailingCursor(self)

    fake_conn = _FailingPgConn()
    with PostgresContextStore(
        "postgresql://cnpg-rw:5432/orgctx",
        embedding_dimension=3,
        auto_migrate=False,
        connect_fn=lambda _url: fake_conn,
    ) as store:
        with pytest.raises(RuntimeError, match="simulated foreign key violation"):
            store.upsert_document(
                ContextDocument(
                    id="d1",
                    source_id="missing-src",
                    external_id="a.md",
                    acl_scope="public",
                )
            )
        assert fake_conn.rollbacks == 1
        assert fake_conn.commits == 0

        with pytest.raises(RuntimeError, match="simulated foreign key violation"):
            store.vector_search([1.0, 0.0, 0.0], acl=CallerACL.for_public())
        assert fake_conn.rollbacks == 2


def test_sqlite_list_documents_get_by_external_id_and_list_chunks_enforce_acl() -> None:
    with SQLiteContextStore(":memory:", embedding_dimension=2) as store:
        store.upsert_source(
            ContextSource(id="src-1", name="Specs", source_type="specs", acl_scope="public")
        )
        store.upsert_document(
            ContextDocument(
                id="src-1:a.md",
                source_id="src-1",
                external_id="a.md",
                title="Public Doc",
                content_hash="h1",
                acl_scope="public",
            )
        )
        store.upsert_document(
            ContextDocument(
                id="src-1:secret.md",
                source_id="src-1",
                external_id="secret.md",
                title="Private Doc",
                content_hash="h2",
                acl_scope="operator-private",
            )
        )
        store.upsert_chunks(
            "src-1:a.md",
            [
                ChunkInput(chunk_index=1, content="second chunk", embedding=[0.0, 1.0]),
                ChunkInput(chunk_index=0, content="first chunk", embedding=[1.0, 0.0]),
            ],
        )
        store.upsert_chunks(
            "src-1:secret.md",
            [ChunkInput(chunk_index=0, content="secret chunk", embedding=[1.0, 0.0])],
        )

        pub_acl = CallerACL.for_public()
        op_acl = CallerACL.for_operator()

        pub_docs = store.list_documents(acl=pub_acl, source_id="src-1")
        assert [d.external_id for d in pub_docs] == ["a.md"]
        assert store.get_document_by_external_id("src-1", "secret.md", acl=pub_acl) is None
        assert store.get_document_by_external_id("src-1", "a.md", acl=pub_acl) is not None

        op_docs = store.list_documents(acl=op_acl, source_id="src-1")
        assert [d.external_id for d in op_docs] == ["a.md", "secret.md"]

        chunks = store.list_chunks("src-1:a.md", acl=pub_acl)
        assert [c.chunk_index for c in chunks] == [0, 1]
        assert store.list_chunks("src-1:secret.md", acl=pub_acl) == []
        assert len(store.list_chunks("src-1:secret.md", acl=op_acl)) == 1


def test_postgres_list_documents_get_by_external_id_and_list_chunks_queries() -> None:
    now = datetime.now(UTC)
    doc_row = (
        "src-1:a.md",
        "src-1",
        "a.md",
        "Doc A",
        "https://forgejo.internal/org/repo/blob/main/a.md",
        "sha256-a",
        "public",
        "default",
        {"commit_sha": "abc"},
        now,
        now,
    )
    chunk_row = (
        "src-1:a.md::chunk-0",
        "src-1:a.md",
        "src-1",
        0,
        "chunk content",
        2,
        "public",
        "default",
        "[1,0]",
        {"content_sha256": "csha"},
        now,
        now,
        "Doc A",
        "https://forgejo.internal/org/repo/blob/main/a.md",
    )
    fake_conn = _RecordingPgConn(queued_rows=[[doc_row], [doc_row], [chunk_row]])

    with PostgresContextStore(
        "postgresql://cnpg:5432/orgctx",
        embedding_dimension=2,
        auto_migrate=False,
        connect_fn=lambda _url: fake_conn,
    ) as store:
        acl = CallerACL.for_workstream("ws-1")
        got_doc = store.get_document_by_external_id("src-1", "a.md", acl=acl)
        assert got_doc is not None and got_doc.id == "src-1:a.md"
        docs = store.list_documents(acl=acl, source_id="src-1", limit=10)
        assert len(docs) == 1
        chunks = store.list_chunks("src-1:a.md", acl=acl, limit=5)
        assert len(chunks) == 1 and chunks[0].chunk_index == 0

        assert "external_id = %s" in fake_conn.queries[0][0]
        assert "acl_scope = ANY(%s)" in fake_conn.queries[0][0]
        assert "ORDER BY external_id ASC, id ASC LIMIT %s" in fake_conn.queries[1][0]
        assert "ORDER BY c.chunk_index ASC, c.id ASC LIMIT %s" in fake_conn.queries[2][0]


def test_postgres_store_reconnects_after_connection_loss() -> None:
    import psycopg

    class _DroppingCursor:
        def __init__(self, fail: bool, rows: list[tuple[Any, ...]]) -> None:
            self._fail = fail
            self._rows = rows

        def __enter__(self) -> _DroppingCursor:
            return self

        def __exit__(self, *_args: Any) -> None:
            return None

        def execute(self, _sql: str, _params: Any = None) -> None:
            if self._fail:
                raise psycopg.OperationalError("the connection is lost")

        def fetchall(self) -> list[tuple[Any, ...]]:
            return self._rows

    class _DroppingConn:
        def __init__(self, *, fail_first: bool = False) -> None:
            self.closed = False
            self.broken = False
            self.fail_first = fail_first
            self.close_calls = 0

        def cursor(self) -> _DroppingCursor:
            return _DroppingCursor(self.fail_first, [("001",)])

        def rollback(self) -> None:
            if self.fail_first:
                raise psycopg.OperationalError("rollback on dead connection")

        def close(self) -> None:
            self.closed = True
            self.close_calls += 1

    conns = [_DroppingConn(fail_first=True), _DroppingConn(fail_first=False)]
    idx = 0

    def connect(_url: str) -> _DroppingConn:
        nonlocal idx
        conn = conns[idx]
        idx += 1
        return conn

    with PostgresContextStore(
        "postgresql://cnpg:5432/orgctx",
        embedding_dimension=2,
        auto_migrate=False,
        connect_fn=connect,
    ) as store:
        assert store.applied_migrations() == ["001"]
        assert idx == 2
        assert conns[0].closed is True

        # Subsequent call when connection is marked broken also reconnects cleanly.
        conns.append(_DroppingConn(fail_first=False))
        conns[1].broken = True
        assert store.applied_migrations() == ["001"]
        assert idx == 3

    with pytest.raises(RuntimeError, match="closed"):
        store.applied_migrations()
