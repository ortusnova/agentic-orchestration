"""Tests for versioned Postgres SQL migrations and migration runner behavior."""

from __future__ import annotations

from typing import Any

import pytest

from org_context import (
    DEFAULT_EMBEDDING_DIMENSION,
    CallerACL,
    MigrationError,
    PostgresContextStore,
    SQLiteContextStore,
    discover_migrations,
)


class _FakePgCursor:
    def __init__(self, conn: _FakePgConn) -> None:
        self._conn = conn
        self._rows: list[tuple[Any, ...]] = []

    def __enter__(self) -> _FakePgCursor:
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        return None

    def execute(self, sql: str, params: tuple[Any, ...] | None = None) -> None:
        self._conn.in_transaction = True
        self._conn.executed.append((sql.strip(), params))
        if self._conn.fail_on_sql and self._conn.fail_on_sql in sql:
            raise RuntimeError("simulated SQL failure")

        normalized = " ".join(sql.split()).lower()
        if normalized.startswith("select version, checksum from org_context_migrations"):
            self._rows = sorted(self._conn.applied.items())
        elif normalized.startswith("select version from org_context_migrations"):
            self._rows = [(v,) for v in sorted(self._conn.applied)]
        elif normalized.startswith("insert into org_context_migrations"):
            assert params is not None
            version, _name, checksum = params
            self._conn.applied[str(version)] = str(checksum)
            self._rows = []
        elif normalized.startswith("update org_context_migrations set checksum"):
            assert params is not None
            checksum, version = params
            self._conn.applied[str(version)] = str(checksum)
            self._rows = []
        elif normalized.startswith("select format_type(a.atttypid, a.atttypmod)"):
            dim = self._conn.column_dim
            self._rows = [(f"vector({dim})",)] if dim else []
        elif normalized.startswith(
            "alter table context_chunks alter column embedding type vector("
        ):
            dim_str = normalized.split("type vector(", 1)[1].split(")", 1)[0]
            self._conn.column_dim = int(dim_str)
            self._rows = []
        else:
            self._rows = []

    def fetchall(self) -> list[tuple[Any, ...]]:
        return list(self._rows)

    def fetchone(self) -> tuple[Any, ...] | None:
        return self._rows[0] if self._rows else None


class _FakePgConn:
    def __init__(self, *, fail_on_sql: str | None = None, column_dim: int | None = None) -> None:
        self.executed: list[tuple[str, tuple[Any, ...] | None]] = []
        self.applied: dict[str, str] = {}
        self.commits = 0
        self.rollbacks = 0
        self.in_transaction = False
        self.closed = False
        self.fail_on_sql = fail_on_sql
        self.column_dim = column_dim

    def cursor(self) -> _FakePgCursor:
        return _FakePgCursor(self)

    def commit(self) -> None:
        self.commits += 1
        self.in_transaction = False

    def rollback(self) -> None:
        self.rollbacks += 1
        self.in_transaction = False

    def close(self) -> None:
        self.closed = True


def test_discover_migrations_contains_001_init_pgvector_and_fts_schema() -> None:
    migrations = discover_migrations()
    assert len(migrations) >= 1
    first = migrations[0]
    assert first.version == "001"
    assert first.filename == "001_init.sql"
    assert len(first.checksum) == 64

    sql = first.sql
    assert "CREATE EXTENSION IF NOT EXISTS vector;" in sql
    assert "CREATE TABLE IF NOT EXISTS org_context_migrations" in sql
    assert "CREATE TABLE IF NOT EXISTS context_sources" in sql
    assert "CREATE TABLE IF NOT EXISTS context_documents" in sql
    assert "CREATE TABLE IF NOT EXISTS context_chunks" in sql
    assert f"embedding   vector({DEFAULT_EMBEDDING_DIMENSION})" in sql
    assert "USING hnsw (embedding vector_cosine_ops)" in sql
    assert "content_tsv tsvector GENERATED ALWAYS AS" in sql
    assert "USING gin (content_tsv)" in sql
    assert "acl_scope IN ('public', 'operator-private')" in sql
    assert "acl_scope LIKE 'workstream:%'" in sql
    assert "idx_context_chunks_acl_scope" in sql
    assert "idx_context_chunks_acl_namespace" in sql


def test_discover_migrations_custom_dimension_rewrites_vector_column() -> None:
    default_mig = discover_migrations()[0]
    custom_mig = discover_migrations(embedding_dimension=768)[0]

    assert "vector(768)" in custom_mig.sql
    assert "vector(1536)" not in custom_mig.sql
    assert custom_mig.checksum != default_mig.checksum


@pytest.mark.parametrize("bad_dim", [0, -1, 16001, True, "768"])
def test_discover_migrations_rejects_invalid_dimension(bad_dim: Any) -> None:
    with pytest.raises(ValueError):
        discover_migrations(embedding_dimension=bad_dim)


def test_sqlite_store_migrations_are_idempotent() -> None:
    with SQLiteContextStore(":memory:", auto_migrate=False) as store:
        assert store.migrate() == ["001", "002"]
        assert store.applied_migrations() == ["001", "002"]
        # Second call is a no-op.
        assert store.migrate() == []
        assert store.applied_migrations() == ["001", "002"]


def test_discover_migrations_contains_002_space_acl_schema() -> None:
    migrations = discover_migrations()
    assert [m.version for m in migrations] == ["001", "002"]
    second = migrations[1]
    assert second.filename == "002_space_acl.sql"
    assert "space_id" in second.sql
    assert "owner_principal" in second.sql
    assert "allowed_groups" in second.sql
    assert "idx_context_chunks_allowed_groups_gin" in second.sql
    assert "acl_scope LIKE 'space:%'" in second.sql


def test_postgres_store_applies_001_init_idempotently() -> None:
    fake_conn = _FakePgConn()
    with PostgresContextStore(
        "postgresql://orgctx:secret@cnpg-rw:5432/orgctx",
        embedding_dimension=768,
        auto_migrate=False,
        connect_fn=lambda _url: fake_conn,
    ) as store:
        assert store.migrate() == ["001", "002"]
        assert store.applied_migrations() == ["001", "002"]
        assert fake_conn.commits == 1
        assert any("CREATE EXTENSION IF NOT EXISTS vector;" in sql for sql, _ in fake_conn.executed)
        assert any("vector(768)" in sql for sql, _ in fake_conn.executed)
        assert any("allowed_groups" in sql for sql, _ in fake_conn.executed)

        # Second migrate is idempotent and does not re-execute migrations.
        prev_count = len(fake_conn.executed)
        assert store.migrate() == []
        assert fake_conn.commits == 2
        new_sqls = [sql for sql, _ in fake_conn.executed[prev_count:]]
        assert not any("CREATE EXTENSION IF NOT EXISTS vector;" in sql for sql in new_sqls)

    assert fake_conn.closed is True


def test_postgres_store_detects_migration_checksum_drift() -> None:
    fake_conn = _FakePgConn(column_dim=1536)
    fake_conn.applied["001"] = "tampered-checksum"

    with PostgresContextStore(
        "postgresql://cnpg-rw:5432/orgctx",
        auto_migrate=False,
        connect_fn=lambda _url: fake_conn,
    ) as store:
        with pytest.raises(MigrationError, match="Checksum mismatch"):
            store.migrate()
        assert fake_conn.rollbacks == 1


def test_postgres_store_migrates_embedding_dimension_safely() -> None:
    """Changing ORG_CONTEXT_EMBED_DIM (e.g. 1536 -> 1024) atomically alters
    context_chunks.embedding, rebuilds HNSW, clears stale vectors, and updates
    001's checksum while remaining fail-closed against arbitrary tampering.
    """
    fake_conn = _FakePgConn(column_dim=1536)
    migs_1536 = discover_migrations(embedding_dimension=1536)
    for m in migs_1536:
        fake_conn.applied[m.version] = m.checksum

    with PostgresContextStore(
        "postgresql://cnpg-rw:5432/orgctx",
        embedding_dimension=1024,
        auto_migrate=False,
        connect_fn=lambda _url: fake_conn,
    ) as store:
        applied = store.migrate()
        assert applied == ["001:dim=1024"]
        assert fake_conn.column_dim == 1024
        sqls = [sql for sql, _ in fake_conn.executed]
        assert any("DROP INDEX IF EXISTS idx_context_chunks_embedding_hnsw" in s for s in sqls)
        assert any("UPDATE context_chunks SET embedding = NULL" in s for s in sqls)
        assert any(
            "ALTER TABLE context_chunks ALTER COLUMN embedding TYPE vector(1024)" in s
            for s in sqls
        )
        assert any("USING hnsw (embedding vector_cosine_ops)" in s for s in sqls)

        # Subsequent migrate is a zero-op because 001's checksum now matches 1024.
        assert store.migrate() == []


def test_postgres_store_rolls_back_on_migration_sql_error() -> None:
    fake_conn = _FakePgConn(fail_on_sql="CREATE EXTENSION IF NOT EXISTS vector")

    with PostgresContextStore(
        "postgresql://cnpg-rw:5432/orgctx",
        auto_migrate=False,
        connect_fn=lambda _url: fake_conn,
    ) as store:
        with pytest.raises(RuntimeError, match="simulated SQL failure"):
            store.migrate()
        assert fake_conn.rollbacks == 1
        assert fake_conn.commits == 0
        assert fake_conn.in_transaction is False


def test_postgres_store_never_leaves_connection_idle_in_transaction() -> None:
    """Regression test: read queries (especially applied_migrations) must close
    their implicit psycopg v3 transaction so connections never sit idle in transaction.
    """
    fake_conn = _FakePgConn()
    public_acl = CallerACL.for_public()

    with PostgresContextStore(
        "postgresql://cnpg-rw:5432/orgctx",
        embedding_dimension=3,
        auto_migrate=True,
        connect_fn=lambda _url: fake_conn,
    ) as store:
        assert fake_conn.in_transaction is False

        assert store.applied_migrations() == ["001", "002"]
        assert fake_conn.in_transaction is False

        assert store.get_source("src-1", acl=public_acl) is None
        assert fake_conn.in_transaction is False

        assert store.list_sources(acl=public_acl) == []
        assert fake_conn.in_transaction is False

        assert store.get_document("doc-1", acl=public_acl) is None
        assert fake_conn.in_transaction is False

        assert store.get_document_by_external_id("src-1", "ext-1", acl=public_acl) is None
        assert fake_conn.in_transaction is False

        assert store.list_documents(acl=public_acl) == []
        assert fake_conn.in_transaction is False

        assert store.get_chunk("chunk-1", acl=public_acl) is None
        assert fake_conn.in_transaction is False

        assert store.list_chunks("doc-1", acl=public_acl) == []
        assert fake_conn.in_transaction is False

        assert store.vector_search([1.0, 0.0, 0.0], acl=public_acl) == []
        assert fake_conn.in_transaction is False

        assert store.fts_search("architecture", acl=public_acl) == []
        assert fake_conn.in_transaction is False

        # Every one of the 10 read-only calls closed its implicit transaction.
        assert fake_conn.rollbacks == 10
        assert fake_conn.commits == 1
