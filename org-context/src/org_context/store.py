"""CNPG PostgreSQL (pgvector + tsvector) store with transparent SQLite fallback."""

from __future__ import annotations

import contextlib
import functools
import json
import math
import os
import re
import sqlite3
import threading
from collections.abc import Callable, Mapping, Sequence
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Protocol, runtime_checkable

import psycopg

from .acl import (
    DEFAULT_NAMESPACE,
    ACLError,
    CallerACL,
    require_caller_acl,
    space_scope,
    validate_acl_scope,
    validate_namespace,
    validate_space_id,
    validate_space_metadata,
)
from .migrations import (
    DEFAULT_EMBEDDING_DIMENSION,
    MigrationError,
    discover_migrations,
)
from .models import (
    ChunkInput,
    ContextChunk,
    ContextDocument,
    ContextSource,
    RankedChunk,
)

ENV_DATABASE_URL = "ORG_CONTEXT_DATABASE_URL"
ENV_SQLITE_PATH = "ORG_CONTEXT_SQLITE_PATH"


def _is_pg_disconnect(exc: BaseException) -> bool:
    return isinstance(exc, (psycopg.OperationalError, psycopg.InterfaceError))


def _retry_pg_disconnect[T](fn: Callable[..., T]) -> Callable[..., T]:
    @functools.wraps(fn)
    def wrapper(self: PostgresContextStore, *args: Any, **kwargs: Any) -> T:
        for attempt in (0, 1):
            try:
                return fn(self, *args, **kwargs)
            except Exception as exc:
                if attempt == 0 and _is_pg_disconnect(exc) and not self._closed:
                    with self._lock:
                        self._reset_conn_quietly()
                    continue
                raise
        raise AssertionError("unreachable")  # pragma: no cover

    return wrapper

_FTS_TOKEN_RE = re.compile(r"[A-Za-z0-9_]+")

_SQLITE_SCHEMA = """
CREATE TABLE IF NOT EXISTS org_context_migrations (
    version    TEXT PRIMARY KEY,
    name       TEXT NOT NULL,
    checksum   TEXT NOT NULL,
    applied_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS context_sources (
    id              TEXT PRIMARY KEY,
    name            TEXT NOT NULL,
    source_type     TEXT NOT NULL,
    uri             TEXT NOT NULL DEFAULT '',
    acl_scope       TEXT NOT NULL
                    CHECK (
                        acl_scope IN ('public', 'operator-private')
                        OR (acl_scope LIKE 'workstream:%' AND length(acl_scope) > 11)
                        OR (acl_scope LIKE 'space:%' AND length(acl_scope) > 6)
                    ),
    namespace       TEXT NOT NULL DEFAULT 'default'
                    CHECK (length(trim(namespace)) > 0),
    space_id        TEXT NOT NULL DEFAULT '',
    owner_principal TEXT NOT NULL DEFAULT '',
    allowed_groups  TEXT NOT NULL DEFAULT '[]',
    metadata        TEXT NOT NULL DEFAULT '{}',
    created_at      TEXT NOT NULL,
    updated_at      TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS context_documents (
    id              TEXT PRIMARY KEY,
    source_id       TEXT NOT NULL REFERENCES context_sources(id) ON DELETE CASCADE,
    external_id     TEXT NOT NULL,
    title           TEXT NOT NULL DEFAULT '',
    uri             TEXT NOT NULL DEFAULT '',
    content_hash    TEXT NOT NULL DEFAULT '',
    acl_scope       TEXT NOT NULL
                    CHECK (
                        acl_scope IN ('public', 'operator-private')
                        OR (acl_scope LIKE 'workstream:%' AND length(acl_scope) > 11)
                        OR (acl_scope LIKE 'space:%' AND length(acl_scope) > 6)
                    ),
    namespace       TEXT NOT NULL DEFAULT 'default'
                    CHECK (length(trim(namespace)) > 0),
    space_id        TEXT NOT NULL DEFAULT '',
    owner_principal TEXT NOT NULL DEFAULT '',
    allowed_groups  TEXT NOT NULL DEFAULT '[]',
    metadata        TEXT NOT NULL DEFAULT '{}',
    created_at      TEXT NOT NULL,
    updated_at      TEXT NOT NULL,
    UNIQUE (source_id, external_id)
);

CREATE TABLE IF NOT EXISTS context_chunks (
    id              TEXT PRIMARY KEY,
    document_id     TEXT NOT NULL REFERENCES context_documents(id) ON DELETE CASCADE,
    source_id       TEXT NOT NULL REFERENCES context_sources(id) ON DELETE CASCADE,
    chunk_index     INTEGER NOT NULL CHECK (chunk_index >= 0),
    content         TEXT NOT NULL,
    token_count     INTEGER NOT NULL DEFAULT 0 CHECK (token_count >= 0),
    acl_scope       TEXT NOT NULL
                    CHECK (
                        acl_scope IN ('public', 'operator-private')
                        OR (acl_scope LIKE 'workstream:%' AND length(acl_scope) > 11)
                        OR (acl_scope LIKE 'space:%' AND length(acl_scope) > 6)
                    ),
    namespace       TEXT NOT NULL DEFAULT 'default'
                    CHECK (length(trim(namespace)) > 0),
    space_id        TEXT NOT NULL DEFAULT '',
    owner_principal TEXT NOT NULL DEFAULT '',
    allowed_groups  TEXT NOT NULL DEFAULT '[]',
    embedding_json  TEXT,
    metadata        TEXT NOT NULL DEFAULT '{}',
    created_at      TEXT NOT NULL,
    updated_at      TEXT NOT NULL,
    UNIQUE (document_id, chunk_index)
);

CREATE INDEX IF NOT EXISTS idx_context_chunks_acl_scope
    ON context_chunks (acl_scope);

CREATE INDEX IF NOT EXISTS idx_context_chunks_acl_namespace
    ON context_chunks (acl_scope, namespace);

CREATE INDEX IF NOT EXISTS idx_context_chunks_space_id
    ON context_chunks (space_id);

CREATE INDEX IF NOT EXISTS idx_context_chunks_owner_principal
    ON context_chunks (owner_principal);

CREATE INDEX IF NOT EXISTS idx_context_chunks_document_id
    ON context_chunks (document_id);

CREATE INDEX IF NOT EXISTS idx_context_chunks_source_id
    ON context_chunks (source_id);

CREATE INDEX IF NOT EXISTS idx_context_documents_source_id
    ON context_documents (source_id);

CREATE INDEX IF NOT EXISTS idx_context_documents_acl_namespace
    ON context_documents (acl_scope, namespace);

CREATE INDEX IF NOT EXISTS idx_context_documents_space_owner
    ON context_documents (space_id, owner_principal);

CREATE INDEX IF NOT EXISTS idx_context_sources_acl_namespace
    ON context_sources (acl_scope, namespace);

CREATE INDEX IF NOT EXISTS idx_context_sources_space_owner
    ON context_sources (space_id, owner_principal);

CREATE VIRTUAL TABLE IF NOT EXISTS context_chunks_fts USING fts5(
    chunk_id UNINDEXED,
    content,
    tokenize = 'porter unicode61'
);

CREATE TRIGGER IF NOT EXISTS trg_context_chunks_ai
AFTER INSERT ON context_chunks BEGIN
    INSERT INTO context_chunks_fts (chunk_id, content)
    VALUES (NEW.id, NEW.content);
END;

CREATE TRIGGER IF NOT EXISTS trg_context_chunks_ad
AFTER DELETE ON context_chunks BEGIN
    DELETE FROM context_chunks_fts WHERE chunk_id = OLD.id;
END;

CREATE TRIGGER IF NOT EXISTS trg_context_chunks_au
AFTER UPDATE OF content ON context_chunks BEGIN
    DELETE FROM context_chunks_fts WHERE chunk_id = OLD.id;
    INSERT INTO context_chunks_fts (chunk_id, content)
    VALUES (NEW.id, NEW.content);
END;
"""


def validate_embedding(
    vector: Sequence[float],
    *,
    expected_dimension: int | None = None,
) -> tuple[float, ...]:
    """Validate and normalize a dense embedding vector."""
    if isinstance(vector, (str, bytes)) or not isinstance(vector, Sequence):
        raise ValueError(f"Embedding must be a sequence of floats, got {type(vector).__name__}")
    if len(vector) == 0:
        raise ValueError("Embedding vector must not be empty")
    values: list[float] = []
    for idx, raw in enumerate(vector):
        if isinstance(raw, bool) or not isinstance(raw, (int, float)):
            raise ValueError(f"Embedding element at index {idx} must be numeric")
        val = float(raw)
        if not math.isfinite(val):
            raise ValueError(f"Embedding element at index {idx} must be finite, got {val!r}")
        values.append(val)
    if expected_dimension is not None and len(values) != expected_dimension:
        raise ValueError(
            f"Embedding dimension mismatch: expected {expected_dimension}, got {len(values)}"
        )
    return tuple(values)


def cosine_similarity(a: Sequence[float], b: Sequence[float]) -> float:
    """Compute cosine similarity between two equal-length dense vectors."""
    if len(a) != len(b):
        raise ValueError(f"Vector dimension mismatch: {len(a)} != {len(b)}")
    if not a:
        raise ValueError("Cannot compute cosine similarity on empty vectors")
    dot = 0.0
    norm_a = 0.0
    norm_b = 0.0
    for x, y in zip(a, b, strict=True):
        dot += x * y
        norm_a += x * x
        norm_b += y * y
    denom = math.sqrt(norm_a) * math.sqrt(norm_b)
    if denom == 0.0:
        return 0.0
    sim = dot / denom
    return max(-1.0, min(1.0, sim))


def format_pgvector(vector: Sequence[float]) -> str:
    """Format a validated embedding sequence as a pgvector literal ``[x,y,...]``."""
    return "[" + ",".join(f"{v:.10g}" for v in vector) + "]"


def parse_pgvector(raw: Any) -> tuple[float, ...] | None:
    """Parse a pgvector value returned by psycopg (text literal or sequence) into floats."""
    if raw is None:
        return None
    if isinstance(raw, str):
        text = raw.strip()
        if not text:
            return None
        if text.startswith("[") and text.endswith("]"):
            inner = text[1:-1].strip()
            if not inner:
                return None
            return tuple(float(part) for part in inner.split(","))
        raise ValueError(f"Unexpected pgvector string literal: {raw!r}")
    if isinstance(raw, Sequence):
        return tuple(float(v) for v in raw)
    raise ValueError(f"Unsupported pgvector value type: {type(raw).__name__}")


def _parse_metadata(raw: Any) -> dict[str, Any]:
    if raw is None:
        return {}
    if isinstance(raw, dict):
        return dict(raw)
    if isinstance(raw, str):
        parsed = json.loads(raw)
        return dict(parsed) if isinstance(parsed, dict) else {}
    return {}


def _parse_allowed_groups(raw: Any) -> tuple[str, ...]:
    if raw is None:
        return ()
    if isinstance(raw, (list, tuple, set, frozenset)):
        return tuple(str(g) for g in raw if str(g).strip())
    if isinstance(raw, str):
        text = raw.strip()
        if not text or text in ("[]", "{}"):
            return ()
        if text.startswith("["):
            parsed = json.loads(text)
            if isinstance(parsed, list):
                return tuple(str(g) for g in parsed if str(g).strip())
        if text.startswith("{") and text.endswith("}"):
            inner = text[1:-1].strip()
            if not inner:
                return ()
            return tuple(part.strip().strip('"') for part in inner.split(",") if part.strip())
    return ()


def _parse_timestamp(raw: Any) -> datetime | None:
    if raw is None:
        return None
    if isinstance(raw, datetime):
        return raw if raw.tzinfo is not None else raw.replace(tzinfo=UTC)
    if isinstance(raw, str):
        dt = datetime.fromisoformat(raw)
        return dt if dt.tzinfo is not None else dt.replace(tzinfo=UTC)
    return None


def _utc_now_iso() -> str:
    return datetime.now(UTC).isoformat()


def _build_fts5_query(query_text: str) -> str | None:
    tokens = _FTS_TOKEN_RE.findall(query_text)
    if not tokens:
        return None
    seen: list[str] = []
    for token in tokens:
        lowered = token.lower()
        if lowered not in seen:
            seen.append(lowered)
    return " OR ".join(f'"{tok}"' for tok in seen)


def _assert_source_acl(src: ContextSource, acl: CallerACL) -> None:
    if not acl.allows_record(
        src.acl_scope,
        src.namespace,
        space_id=src.space_id,
        owner_principal=src.owner_principal,
        allowed_groups=src.allowed_groups,
    ):
        raise ACLError(f"Defense-in-depth ACL violation on source {src.id!r}")


def _assert_document_acl(doc: ContextDocument, acl: CallerACL) -> None:
    if not acl.allows_record(
        doc.acl_scope,
        doc.namespace,
        space_id=doc.space_id,
        owner_principal=doc.owner_principal,
        allowed_groups=doc.allowed_groups,
    ):
        raise ACLError(f"Defense-in-depth ACL violation on document {doc.id!r}")


def _assert_chunk_acl(chunk: ContextChunk, acl: CallerACL) -> None:
    if not acl.allows_record(
        chunk.acl_scope,
        chunk.namespace,
        space_id=chunk.space_id,
        owner_principal=chunk.owner_principal,
        allowed_groups=chunk.allowed_groups,
    ):
        raise ACLError(
            f"Defense-in-depth ACL violation: chunk {chunk.id!r} "
            f"(scope={chunk.acl_scope!r}, namespace={chunk.namespace!r}, "
            f"space_id={chunk.space_id!r}) is outside caller ACL"
        )


def _normalize_source_ids(source_ids: Sequence[str] | None) -> tuple[str, ...] | None:
    if source_ids is None:
        return None
    return tuple(dict.fromkeys(str(s) for s in source_ids))


@runtime_checkable
class ContextStore(Protocol):
    """Storage interface implemented by both CNPG PostgreSQL and SQLite fallback stores."""

    @property
    def backend_name(self) -> str: ...

    @property
    def embedding_dimension(self) -> int | None: ...

    def migrate(self) -> list[str]: ...

    def applied_migrations(self) -> list[str]: ...

    def upsert_source(self, source: ContextSource) -> ContextSource: ...

    def get_source(self, source_id: str, *, acl: CallerACL) -> ContextSource | None: ...

    def list_sources(
        self,
        *,
        acl: CallerACL,
        source_type: str | None = None,
    ) -> list[ContextSource]: ...

    def upsert_document(self, document: ContextDocument) -> ContextDocument: ...

    def get_document(self, document_id: str, *, acl: CallerACL) -> ContextDocument | None: ...

    def get_document_by_external_id(
        self,
        source_id: str,
        external_id: str,
        *,
        acl: CallerACL,
    ) -> ContextDocument | None: ...

    def list_documents(
        self,
        *,
        acl: CallerACL,
        source_id: str | None = None,
        limit: int | None = None,
    ) -> list[ContextDocument]: ...

    def delete_document(self, document_id: str, *, acl: CallerACL) -> bool: ...

    def sync_space_acl(
        self,
        *,
        source_id: str,
        space_id: str,
        owner_principal: str = "",
        allowed_groups: Sequence[str] = (),
        namespace: str = DEFAULT_NAMESPACE,
    ) -> int: ...

    def upsert_chunks(
        self,
        document_id: str,
        chunks: Sequence[ChunkInput],
        *,
        replace_existing: bool = False,
    ) -> list[ContextChunk]: ...

    def get_chunk(self, chunk_id: str, *, acl: CallerACL) -> ContextChunk | None: ...

    def list_chunks(
        self,
        document_id: str,
        *,
        acl: CallerACL,
        limit: int | None = None,
    ) -> list[ContextChunk]: ...

    def vector_search(
        self,
        query_embedding: Sequence[float],
        *,
        acl: CallerACL,
        limit: int = 20,
        source_ids: Sequence[str] | None = None,
    ) -> list[RankedChunk]: ...

    def fts_search(
        self,
        query_text: str,
        *,
        acl: CallerACL,
        limit: int = 20,
        source_ids: Sequence[str] | None = None,
    ) -> list[RankedChunk]: ...

    def close(self) -> None: ...


class PostgresContextStore:
    """CNPG PostgreSQL storage backend using psycopg v3, pgvector, and tsvector."""

    backend_name = "postgres"

    def __init__(
        self,
        database_url: str,
        *,
        embedding_dimension: int = DEFAULT_EMBEDDING_DIMENSION,
        auto_migrate: bool = False,
        connect_fn: Callable[[str], Any] | None = None,
    ) -> None:
        if not database_url or not database_url.startswith(("postgres://", "postgresql://")):
            raise ValueError(
                "PostgresContextStore requires a postgres:// or postgresql:// connection URL"
            )
        self._database_url = database_url
        self._embedding_dimension = embedding_dimension
        self._connect_fn = connect_fn or psycopg.connect
        self._lock = threading.RLock()
        self._closed = False
        self._conn = self._connect_fn(database_url)
        if auto_migrate:
            self.migrate()

    @property
    def embedding_dimension(self) -> int | None:
        return self._embedding_dimension

    def __enter__(self) -> PostgresContextStore:
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.close()

    def close(self) -> None:
        with self._lock:
            self._closed = True
            self._reset_conn_quietly()

    def _reset_conn_quietly(self) -> None:
        conn = self._conn
        self._conn = None
        if conn is not None:
            close_fn = getattr(conn, "close", None)
            if callable(close_fn):
                with contextlib.suppress(Exception):
                    close_fn()

    def _require_conn(self) -> Any:
        if self._closed:
            raise RuntimeError("PostgresContextStore connection is closed")
        conn = self._conn
        if (
            conn is None
            or bool(getattr(conn, "closed", False))
            or bool(getattr(conn, "broken", False))
        ):
            self._reset_conn_quietly()
            conn = self._connect_fn(self._database_url)
            self._conn = conn
        return conn

    def _rollback_quietly(self, conn: Any) -> None:
        if bool(getattr(conn, "closed", False)) or bool(getattr(conn, "broken", False)):
            if conn is self._conn:
                self._reset_conn_quietly()
            return
        rollback = getattr(conn, "rollback", None)
        if callable(rollback):
            try:
                rollback()
            except Exception:
                if conn is self._conn:
                    self._reset_conn_quietly()

    @_retry_pg_disconnect
    def migrate(self) -> list[str]:
        """Apply all pending versioned SQL migrations idempotently."""
        migrations = discover_migrations(embedding_dimension=self._embedding_dimension)
        applied_now: list[str] = []
        with self._lock:
            conn = self._require_conn()
            try:
                with conn.cursor() as cur:
                    cur.execute(
                        """
                        CREATE TABLE IF NOT EXISTS org_context_migrations (
                            version    TEXT PRIMARY KEY,
                            name       TEXT NOT NULL,
                            checksum   TEXT NOT NULL,
                            applied_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
                        )
                        """
                    )
                    cur.execute(
                        "SELECT version, checksum FROM org_context_migrations ORDER BY version ASC"
                    )
                    existing = {row[0]: row[1] for row in cur.fetchall()}

                    for mig in migrations:
                        if mig.version in existing:
                            if existing[mig.version] != mig.checksum:
                                if mig.version == "001" and self._reconcile_embedding_dimension(
                                    cur,
                                    stored_checksum=existing[mig.version],
                                    target_checksum=mig.checksum,
                                ):
                                    applied_now.append(f"001:dim={self._embedding_dimension}")
                                    continue
                                raise MigrationError(
                                    f"Checksum mismatch for applied migration {mig.version} "
                                    f"({mig.filename}): stored={existing[mig.version]!r}, "
                                    f"current={mig.checksum!r}"
                                )
                            continue
                        cur.execute(mig.sql)
                        cur.execute(
                            """
                            INSERT INTO org_context_migrations (version, name, checksum)
                            VALUES (%s, %s, %s)
                            """,
                            (mig.version, mig.name, mig.checksum),
                        )
                        applied_now.append(mig.version)
                conn.commit()
            except Exception:
                self._rollback_quietly(conn)
                raise
        return applied_now

    def _reconcile_embedding_dimension(
        self,
        cur: Any,
        *,
        stored_checksum: str,
        target_checksum: str,
    ) -> bool:
        """Atomically migrate ``context_chunks.embedding`` when ``ORG_CONTEXT_EMBED_DIM`` changes.

        Only runs when the stored checksum for migration ``001`` matches the
        exact ``001_init.sql`` checksum of the live column's current dimension
        (fail-closed against arbitrary migration tampering). Clears incompatible
        prior vectors, alters the column type, rebuilds the cosine HNSW index,
        and updates the recorded ``001`` checksum so future starts are no-ops.
        """
        cur.execute(
            """
            SELECT format_type(a.atttypid, a.atttypmod)
            FROM pg_attribute a
            JOIN pg_class c ON c.oid = a.attrelid
            JOIN pg_namespace n ON n.oid = c.relnamespace
            WHERE c.relname = 'context_chunks'
              AND n.nspname = current_schema()
              AND a.attname = 'embedding'
              AND NOT a.attisdropped
            """
        )
        row = cur.fetchone()
        if not row or not row[0]:
            return False
        match = re.fullmatch(r"vector\((\d+)\)", str(row[0]).strip())
        if not match:
            return False
        current_dim = int(match.group(1))
        if current_dim == self._embedding_dimension:
            return False
        prev_migrations = discover_migrations(embedding_dimension=current_dim)
        prev_init = next((m for m in prev_migrations if m.version == "001"), None)
        if prev_init is None or stored_checksum != prev_init.checksum:
            return False

        new_dim = int(self._embedding_dimension)
        cur.execute("DROP INDEX IF EXISTS idx_context_chunks_embedding_hnsw")
        cur.execute("UPDATE context_chunks SET embedding = NULL WHERE embedding IS NOT NULL")
        cur.execute(f"ALTER TABLE context_chunks ALTER COLUMN embedding TYPE vector({new_dim})")
        cur.execute(
            "CREATE INDEX IF NOT EXISTS idx_context_chunks_embedding_hnsw "
            "ON context_chunks USING hnsw (embedding vector_cosine_ops)"
        )
        cur.execute(
            "UPDATE org_context_migrations SET checksum = %s WHERE version = %s",
            (target_checksum, "001"),
        )
        return True

    @_retry_pg_disconnect
    def applied_migrations(self) -> list[str]:
        with self._lock:
            conn = self._require_conn()
            try:
                with conn.cursor() as cur:
                    cur.execute(
                        "SELECT version FROM org_context_migrations ORDER BY version ASC"
                    )
                    return [str(row[0]) for row in cur.fetchall()]
            finally:
                # End the implicit psycopg v3 read transaction so the Postgres
                # backend returns to idle instead of sitting idle in transaction.
                self._rollback_quietly(conn)

    @_retry_pg_disconnect
    def upsert_source(self, source: ContextSource) -> ContextSource:
        acl_scope = validate_acl_scope(source.acl_scope)
        namespace = validate_namespace(source.namespace)
        space_id, owner_principal, allowed_groups = validate_space_metadata(
            acl_scope=acl_scope,
            space_id=source.space_id,
            owner_principal=source.owner_principal,
            allowed_groups=source.allowed_groups,
        )
        if not source.id.strip():
            raise ValueError("source.id must not be empty")
        if not source.name.strip():
            raise ValueError("source.name must not be empty")
        if not source.source_type.strip():
            raise ValueError("source.source_type must not be empty")

        with self._lock:
            conn = self._require_conn()
            try:
                with conn.cursor() as cur:
                    cur.execute(
                        """
                        INSERT INTO context_sources (
                            id, name, source_type, uri, acl_scope, namespace,
                            space_id, owner_principal, allowed_groups, metadata
                        )
                        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s::text[], %s::jsonb)
                        ON CONFLICT (id) DO UPDATE SET
                            name = EXCLUDED.name,
                            source_type = EXCLUDED.source_type,
                            uri = EXCLUDED.uri,
                            acl_scope = EXCLUDED.acl_scope,
                            namespace = EXCLUDED.namespace,
                            space_id = EXCLUDED.space_id,
                            owner_principal = EXCLUDED.owner_principal,
                            allowed_groups = EXCLUDED.allowed_groups,
                            metadata = EXCLUDED.metadata,
                            updated_at = NOW()
                        RETURNING id, name, source_type, uri, acl_scope, namespace,
                                  metadata, created_at, updated_at,
                                  space_id, owner_principal, allowed_groups
                        """,
                        (
                            source.id,
                            source.name,
                            source.source_type,
                            source.uri,
                            acl_scope,
                            namespace,
                            space_id,
                            owner_principal,
                            list(allowed_groups),
                            json.dumps(source.metadata),
                        ),
                    )
                    row = cur.fetchone()
                conn.commit()
            except Exception:
                self._rollback_quietly(conn)
                raise
        return _row_to_source(row)

    @_retry_pg_disconnect
    def get_source(self, source_id: str, *, acl: CallerACL) -> ContextSource | None:
        caller_acl = require_caller_acl(acl)
        if caller_acl.is_empty:
            return None
        clauses = ["id = %s"]
        params: list[Any] = [source_id]
        acl_clauses, acl_params = _pg_acl_clauses(caller_acl)
        clauses.extend(acl_clauses)
        params.extend(acl_params)

        sql = (
            "SELECT id, name, source_type, uri, acl_scope, namespace, "
            "metadata, created_at, updated_at, space_id, owner_principal, allowed_groups "
            f"FROM context_sources WHERE {' AND '.join(clauses)}"
        )
        with self._lock:
            conn = self._require_conn()
            try:
                with conn.cursor() as cur:
                    cur.execute(sql, tuple(params))
                    row = cur.fetchone()
            finally:
                self._rollback_quietly(conn)
        if row is None:
            return None
        src = _row_to_source(row)
        _assert_source_acl(src, caller_acl)
        return src

    @_retry_pg_disconnect
    def list_sources(
        self,
        *,
        acl: CallerACL,
        source_type: str | None = None,
    ) -> list[ContextSource]:
        caller_acl = require_caller_acl(acl)
        if caller_acl.is_empty:
            return []
        clauses, params = _pg_acl_clauses(caller_acl)
        if source_type is not None:
            clauses.append("source_type = %s")
            params.append(source_type)

        sql = (
            "SELECT id, name, source_type, uri, acl_scope, namespace, "
            "metadata, created_at, updated_at, space_id, owner_principal, allowed_groups "
            f"FROM context_sources WHERE {' AND '.join(clauses)} ORDER BY id ASC"
        )
        with self._lock:
            conn = self._require_conn()
            try:
                with conn.cursor() as cur:
                    cur.execute(sql, tuple(params))
                    rows = cur.fetchall()
            finally:
                self._rollback_quietly(conn)
        sources = [_row_to_source(row) for row in rows]
        for src in sources:
            _assert_source_acl(src, caller_acl)
        return sources

    @_retry_pg_disconnect
    def upsert_document(self, document: ContextDocument) -> ContextDocument:
        acl_scope = validate_acl_scope(document.acl_scope)
        namespace = validate_namespace(document.namespace)
        space_id, owner_principal, allowed_groups = validate_space_metadata(
            acl_scope=acl_scope,
            space_id=document.space_id,
            owner_principal=document.owner_principal,
            allowed_groups=document.allowed_groups,
        )
        if not document.id.strip():
            raise ValueError("document.id must not be empty")
        if not document.source_id.strip():
            raise ValueError("document.source_id must not be empty")
        if not document.external_id.strip():
            raise ValueError("document.external_id must not be empty")

        with self._lock:
            conn = self._require_conn()
            try:
                with conn.cursor() as cur:
                    cur.execute(
                        """
                        INSERT INTO context_documents (
                            id, source_id, external_id, title, uri, content_hash,
                            acl_scope, namespace, space_id, owner_principal, allowed_groups,
                            metadata
                        )
                        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s::text[], %s::jsonb)
                        ON CONFLICT (id) DO UPDATE SET
                            source_id = EXCLUDED.source_id,
                            external_id = EXCLUDED.external_id,
                            title = EXCLUDED.title,
                            uri = EXCLUDED.uri,
                            content_hash = EXCLUDED.content_hash,
                            acl_scope = EXCLUDED.acl_scope,
                            namespace = EXCLUDED.namespace,
                            space_id = EXCLUDED.space_id,
                            owner_principal = EXCLUDED.owner_principal,
                            allowed_groups = EXCLUDED.allowed_groups,
                            metadata = EXCLUDED.metadata,
                            updated_at = NOW()
                        RETURNING id, source_id, external_id, title, uri, content_hash,
                                  acl_scope, namespace, metadata, created_at, updated_at,
                                  space_id, owner_principal, allowed_groups
                        """,
                        (
                            document.id,
                            document.source_id,
                            document.external_id,
                            document.title,
                            document.uri,
                            document.content_hash,
                            acl_scope,
                            namespace,
                            space_id,
                            owner_principal,
                            list(allowed_groups),
                            json.dumps(document.metadata),
                        ),
                    )
                    row = cur.fetchone()
                conn.commit()
            except Exception:
                self._rollback_quietly(conn)
                raise
        return _row_to_document(row)

    @_retry_pg_disconnect
    def get_document(self, document_id: str, *, acl: CallerACL) -> ContextDocument | None:
        caller_acl = require_caller_acl(acl)
        if caller_acl.is_empty:
            return None
        clauses = ["id = %s"]
        params: list[Any] = [document_id]
        acl_clauses, acl_params = _pg_acl_clauses(caller_acl)
        clauses.extend(acl_clauses)
        params.extend(acl_params)

        sql = (
            "SELECT id, source_id, external_id, title, uri, content_hash, "
            "acl_scope, namespace, metadata, created_at, updated_at, "
            "space_id, owner_principal, allowed_groups "
            f"FROM context_documents WHERE {' AND '.join(clauses)}"
        )
        with self._lock:
            conn = self._require_conn()
            try:
                with conn.cursor() as cur:
                    cur.execute(sql, tuple(params))
                    row = cur.fetchone()
            finally:
                self._rollback_quietly(conn)
        if row is None:
            return None
        doc = _row_to_document(row)
        _assert_document_acl(doc, caller_acl)
        return doc

    @_retry_pg_disconnect
    def get_document_by_external_id(
        self,
        source_id: str,
        external_id: str,
        *,
        acl: CallerACL,
    ) -> ContextDocument | None:
        caller_acl = require_caller_acl(acl)
        if caller_acl.is_empty:
            return None
        clauses = ["source_id = %s", "external_id = %s"]
        params: list[Any] = [source_id, external_id]
        acl_clauses, acl_params = _pg_acl_clauses(caller_acl)
        clauses.extend(acl_clauses)
        params.extend(acl_params)

        sql = (
            "SELECT id, source_id, external_id, title, uri, content_hash, "
            "acl_scope, namespace, metadata, created_at, updated_at, "
            "space_id, owner_principal, allowed_groups "
            f"FROM context_documents WHERE {' AND '.join(clauses)}"
        )
        with self._lock:
            conn = self._require_conn()
            try:
                with conn.cursor() as cur:
                    cur.execute(sql, tuple(params))
                    row = cur.fetchone()
            finally:
                self._rollback_quietly(conn)
        if row is None:
            return None
        doc = _row_to_document(row)
        _assert_document_acl(doc, caller_acl)
        return doc

    @_retry_pg_disconnect
    def list_documents(
        self,
        *,
        acl: CallerACL,
        source_id: str | None = None,
        limit: int | None = None,
    ) -> list[ContextDocument]:
        caller_acl = require_caller_acl(acl)
        if caller_acl.is_empty or (limit is not None and limit <= 0):
            return []
        clauses, params = _pg_acl_clauses(caller_acl)
        if source_id is not None:
            clauses.append("source_id = %s")
            params.append(source_id)

        sql = (
            "SELECT id, source_id, external_id, title, uri, content_hash, "
            "acl_scope, namespace, metadata, created_at, updated_at, "
            "space_id, owner_principal, allowed_groups "
            f"FROM context_documents WHERE {' AND '.join(clauses)} "
            "ORDER BY external_id ASC, id ASC"
        )
        if limit is not None:
            sql += " LIMIT %s"
            params.append(int(limit))
        with self._lock:
            conn = self._require_conn()
            try:
                with conn.cursor() as cur:
                    cur.execute(sql, tuple(params))
                    rows = cur.fetchall()
            finally:
                self._rollback_quietly(conn)
        docs = [_row_to_document(row) for row in rows]
        for doc in docs:
            _assert_document_acl(doc, caller_acl)
        return docs

    @_retry_pg_disconnect
    def delete_document(self, document_id: str, *, acl: CallerACL) -> bool:
        caller_acl = require_caller_acl(acl)
        if caller_acl.is_empty:
            return False
        clauses = ["id = %s"]
        params: list[Any] = [document_id]
        acl_clauses, acl_params = _pg_acl_clauses(caller_acl)
        clauses.extend(acl_clauses)
        params.extend(acl_params)

        with self._lock:
            conn = self._require_conn()
            try:
                with conn.cursor() as cur:
                    cur.execute(
                        f"DELETE FROM context_documents WHERE {' AND '.join(clauses)}",
                        tuple(params),
                    )
                    deleted = cur.rowcount > 0
                conn.commit()
            except Exception:
                self._rollback_quietly(conn)
                raise
        return deleted

    @_retry_pg_disconnect
    def sync_space_acl(
        self,
        *,
        source_id: str,
        space_id: str,
        owner_principal: str = "",
        allowed_groups: Sequence[str] = (),
        namespace: str = DEFAULT_NAMESPACE,
    ) -> int:
        norm_ns = validate_namespace(namespace)
        norm_space = validate_space_id(space_id)
        acl_scope = space_scope(norm_space)
        norm_space, norm_owner, norm_groups = validate_space_metadata(
            acl_scope=acl_scope,
            space_id=norm_space,
            owner_principal=owner_principal,
            allowed_groups=allowed_groups,
        )
        groups_list = list(norm_groups)
        with self._lock:
            conn = self._require_conn()
            try:
                with conn.cursor() as cur:
                    cur.execute(
                        """
                        UPDATE context_documents
                        SET owner_principal = %s,
                            allowed_groups = %s::text[],
                            namespace = %s,
                            updated_at = NOW()
                        WHERE source_id = %s
                          AND space_id = %s
                          AND acl_scope = %s
                          AND (
                              owner_principal <> %s
                              OR allowed_groups <> %s::text[]
                              OR namespace <> %s
                          )
                        """,
                        (
                            norm_owner,
                            groups_list,
                            norm_ns,
                            source_id,
                            norm_space,
                            acl_scope,
                            norm_owner,
                            groups_list,
                            norm_ns,
                        ),
                    )
                    updated_docs = cur.rowcount
                    cur.execute(
                        """
                        UPDATE context_chunks
                        SET owner_principal = %s,
                            allowed_groups = %s::text[],
                            namespace = %s,
                            updated_at = NOW()
                        WHERE source_id = %s
                          AND space_id = %s
                          AND acl_scope = %s
                          AND (
                              owner_principal <> %s
                              OR allowed_groups <> %s::text[]
                              OR namespace <> %s
                          )
                        """,
                        (
                            norm_owner,
                            groups_list,
                            norm_ns,
                            source_id,
                            norm_space,
                            acl_scope,
                            norm_owner,
                            groups_list,
                            norm_ns,
                        ),
                    )
                conn.commit()
            except Exception:
                self._rollback_quietly(conn)
                raise
        return int(updated_docs)

    @_retry_pg_disconnect
    def upsert_chunks(
        self,
        document_id: str,
        chunks: Sequence[ChunkInput],
        *,
        replace_existing: bool = False,
    ) -> list[ContextChunk]:
        with self._lock:
            conn = self._require_conn()
            try:
                with conn.cursor() as cur:
                    cur.execute(
                        """
                        SELECT id, source_id, title, uri, acl_scope, namespace,
                               space_id, owner_principal, allowed_groups
                        FROM context_documents
                        WHERE id = %s
                        """,
                        (document_id,),
                    )
                    doc_row = cur.fetchone()
                    if doc_row is None:
                        raise KeyError(f"Document {document_id!r} does not exist")
                    (
                        _,
                        source_id,
                        doc_title,
                        doc_uri,
                        doc_acl,
                        doc_ns,
                        doc_space,
                        doc_owner,
                        doc_groups,
                    ) = doc_row
                    doc_groups_tuple = _parse_allowed_groups(doc_groups)

                    if replace_existing:
                        cur.execute(
                            "DELETE FROM context_chunks WHERE document_id = %s",
                            (document_id,),
                        )

                    persisted: list[ContextChunk] = []
                    for item in chunks:
                        if item.chunk_index < 0:
                            raise ValueError(f"chunk_index must be >= 0, got {item.chunk_index}")
                        if item.token_count < 0:
                            raise ValueError(f"token_count must be >= 0, got {item.token_count}")
                        chunk_id = item.id or f"{document_id}::chunk-{item.chunk_index}"
                        chunk_acl = (
                            validate_acl_scope(item.acl_scope)
                            if item.acl_scope is not None
                            else validate_acl_scope(doc_acl)
                        )
                        chunk_ns = (
                            validate_namespace(item.namespace)
                            if item.namespace is not None
                            else validate_namespace(doc_ns)
                        )
                        chunk_space, chunk_owner, chunk_groups = validate_space_metadata(
                            acl_scope=chunk_acl,
                            space_id=(
                                item.space_id
                                if item.space_id is not None
                                else str(doc_space or "")
                            ),
                            owner_principal=(
                                item.owner_principal
                                if item.owner_principal is not None
                                else str(doc_owner or "")
                            ),
                            allowed_groups=(
                                item.allowed_groups
                                if item.allowed_groups is not None
                                else doc_groups_tuple
                            ),
                        )
                        embedding_literal: str | None = None
                        if item.embedding is not None:
                            validated_vec = validate_embedding(
                                item.embedding,
                                expected_dimension=self._embedding_dimension,
                            )
                            embedding_literal = format_pgvector(validated_vec)

                        cur.execute(
                            """
                            INSERT INTO context_chunks (
                                id, document_id, source_id, chunk_index, content,
                                token_count, acl_scope, namespace,
                                space_id, owner_principal, allowed_groups,
                                embedding, metadata
                            )
                            VALUES (
                                %s, %s, %s, %s, %s,
                                %s, %s, %s,
                                %s, %s, %s::text[],
                                %s::vector, %s::jsonb
                            )
                            ON CONFLICT (id) DO UPDATE SET
                                document_id = EXCLUDED.document_id,
                                source_id = EXCLUDED.source_id,
                                chunk_index = EXCLUDED.chunk_index,
                                content = EXCLUDED.content,
                                token_count = EXCLUDED.token_count,
                                acl_scope = EXCLUDED.acl_scope,
                                namespace = EXCLUDED.namespace,
                                space_id = EXCLUDED.space_id,
                                owner_principal = EXCLUDED.owner_principal,
                                allowed_groups = EXCLUDED.allowed_groups,
                                embedding = EXCLUDED.embedding,
                                metadata = EXCLUDED.metadata,
                                updated_at = NOW()
                            RETURNING id, document_id, source_id, chunk_index, content,
                                      token_count, acl_scope, namespace, embedding::text,
                                      metadata, created_at, updated_at,
                                      space_id, owner_principal, allowed_groups
                            """,
                            (
                                chunk_id,
                                document_id,
                                source_id,
                                item.chunk_index,
                                item.content,
                                item.token_count,
                                chunk_acl,
                                chunk_ns,
                                chunk_space,
                                chunk_owner,
                                list(chunk_groups),
                                embedding_literal,
                                json.dumps(item.metadata),
                            ),
                        )
                        row = cur.fetchone()
                        persisted.append(_row_to_chunk(row, title=doc_title, uri=doc_uri))
                conn.commit()
            except Exception:
                self._rollback_quietly(conn)
                raise
        return persisted

    @_retry_pg_disconnect
    def get_chunk(self, chunk_id: str, *, acl: CallerACL) -> ContextChunk | None:
        caller_acl = require_caller_acl(acl)
        if caller_acl.is_empty:
            return None
        clauses = ["c.id = %s"]
        params: list[Any] = [chunk_id]
        acl_clauses, acl_params = _pg_acl_clauses(caller_acl, table_alias="c.")
        clauses.extend(acl_clauses)
        params.extend(acl_params)

        sql = (
            "SELECT c.id, c.document_id, c.source_id, c.chunk_index, c.content, "
            "c.token_count, c.acl_scope, c.namespace, c.embedding::text, "
            "c.metadata, c.created_at, c.updated_at, "
            "c.space_id, c.owner_principal, c.allowed_groups, "
            "d.title, d.uri "
            "FROM context_chunks c "
            "JOIN context_documents d ON d.id = c.document_id "
            f"WHERE {' AND '.join(clauses)}"
        )
        with self._lock:
            conn = self._require_conn()
            try:
                with conn.cursor() as cur:
                    cur.execute(sql, tuple(params))
                    row = cur.fetchone()
            finally:
                self._rollback_quietly(conn)
        if row is None:
            return None
        chunk = _pg_joined_row_to_chunk(row)
        _assert_chunk_acl(chunk, caller_acl)
        return chunk

    @_retry_pg_disconnect
    def list_chunks(
        self,
        document_id: str,
        *,
        acl: CallerACL,
        limit: int | None = None,
    ) -> list[ContextChunk]:
        caller_acl = require_caller_acl(acl)
        if caller_acl.is_empty or (limit is not None and limit <= 0):
            return []
        clauses = ["c.document_id = %s"]
        params: list[Any] = [document_id]
        acl_clauses, acl_params = _pg_acl_clauses(caller_acl, table_alias="c.")
        clauses.extend(acl_clauses)
        params.extend(acl_params)

        sql = (
            "SELECT c.id, c.document_id, c.source_id, c.chunk_index, c.content, "
            "c.token_count, c.acl_scope, c.namespace, c.embedding::text, "
            "c.metadata, c.created_at, c.updated_at, "
            "c.space_id, c.owner_principal, c.allowed_groups, "
            "d.title, d.uri "
            "FROM context_chunks c "
            "JOIN context_documents d ON d.id = c.document_id "
            f"WHERE {' AND '.join(clauses)} "
            "ORDER BY c.chunk_index ASC, c.id ASC"
        )
        if limit is not None:
            sql += " LIMIT %s"
            params.append(int(limit))
        with self._lock:
            conn = self._require_conn()
            try:
                with conn.cursor() as cur:
                    cur.execute(sql, tuple(params))
                    rows = cur.fetchall()
            finally:
                self._rollback_quietly(conn)
        chunks: list[ContextChunk] = []
        for row in rows:
            chunk = _pg_joined_row_to_chunk(row)
            _assert_chunk_acl(chunk, caller_acl)
            chunks.append(chunk)
        return chunks

    @_retry_pg_disconnect
    def vector_search(
        self,
        query_embedding: Sequence[float],
        *,
        acl: CallerACL,
        limit: int = 20,
        source_ids: Sequence[str] | None = None,
    ) -> list[RankedChunk]:
        caller_acl = require_caller_acl(acl)
        if caller_acl.is_empty or limit <= 0:
            return []
        norm_sources = _normalize_source_ids(source_ids)
        if norm_sources is not None and not norm_sources:
            return []

        vec = validate_embedding(
            query_embedding,
            expected_dimension=self._embedding_dimension,
        )
        vec_literal = format_pgvector(vec)

        clauses = ["c.embedding IS NOT NULL"]
        params: list[Any] = [vec_literal]
        acl_clauses, acl_params = _pg_acl_clauses(caller_acl, table_alias="c.")
        clauses.extend(acl_clauses)
        params.extend(acl_params)
        if norm_sources is not None:
            clauses.append("c.source_id = ANY(%s)")
            params.append(list(norm_sources))
        params.extend([vec_literal, int(limit)])

        sql = (
            "SELECT c.id, c.document_id, c.source_id, c.chunk_index, c.content, "
            "c.token_count, c.acl_scope, c.namespace, c.embedding::text, "
            "c.metadata, c.created_at, c.updated_at, "
            "c.space_id, c.owner_principal, c.allowed_groups, "
            "d.title, d.uri, "
            "(1.0 - (c.embedding <=> %s::vector)) AS score "
            "FROM context_chunks c "
            "JOIN context_documents d ON d.id = c.document_id "
            f"WHERE {' AND '.join(clauses)} "
            "ORDER BY c.embedding <=> %s::vector ASC, c.id ASC "
            "LIMIT %s"
        )
        with self._lock:
            conn = self._require_conn()
            try:
                with conn.cursor() as cur:
                    cur.execute(sql, tuple(params))
                    rows = cur.fetchall()
            finally:
                self._rollback_quietly(conn)

        results: list[RankedChunk] = []
        for idx, row in enumerate(rows, start=1):
            chunk, score = _pg_scored_row_to_chunk(row)
            _assert_chunk_acl(chunk, caller_acl)
            results.append(RankedChunk(chunk=chunk, score=score, rank=idx))
        return results

    @_retry_pg_disconnect
    def fts_search(
        self,
        query_text: str,
        *,
        acl: CallerACL,
        limit: int = 20,
        source_ids: Sequence[str] | None = None,
    ) -> list[RankedChunk]:
        caller_acl = require_caller_acl(acl)
        if caller_acl.is_empty or limit <= 0 or not query_text.strip():
            return []
        norm_sources = _normalize_source_ids(source_ids)
        if norm_sources is not None and not norm_sources:
            return []

        clauses = ["c.content_tsv @@ q.tsq"]
        params: list[Any] = [query_text]
        acl_clauses, acl_params = _pg_acl_clauses(caller_acl, table_alias="c.")
        clauses.extend(acl_clauses)
        params.extend(acl_params)
        if norm_sources is not None:
            clauses.append("c.source_id = ANY(%s)")
            params.append(list(norm_sources))
        params.append(int(limit))

        sql = (
            "WITH q AS (SELECT websearch_to_tsquery('english', %s) AS tsq) "
            "SELECT c.id, c.document_id, c.source_id, c.chunk_index, c.content, "
            "c.token_count, c.acl_scope, c.namespace, c.embedding::text, "
            "c.metadata, c.created_at, c.updated_at, "
            "c.space_id, c.owner_principal, c.allowed_groups, "
            "d.title, d.uri, "
            "ts_rank_cd(c.content_tsv, q.tsq) AS score "
            "FROM context_chunks c "
            "JOIN context_documents d ON d.id = c.document_id "
            "CROSS JOIN q "
            f"WHERE {' AND '.join(clauses)} "
            "ORDER BY score DESC, c.id ASC "
            "LIMIT %s"
        )
        with self._lock:
            conn = self._require_conn()
            try:
                with conn.cursor() as cur:
                    cur.execute(sql, tuple(params))
                    rows = cur.fetchall()
            finally:
                self._rollback_quietly(conn)

        results: list[RankedChunk] = []
        for idx, row in enumerate(rows, start=1):
            chunk, score = _pg_scored_row_to_chunk(row)
            _assert_chunk_acl(chunk, caller_acl)
            results.append(RankedChunk(chunk=chunk, score=score, rank=idx))
        return results


class SQLiteContextStore:
    """Transparent SQLite + FTS5 + Python cosine-vector fallback store."""

    backend_name = "sqlite"

    def __init__(
        self,
        path: str | Path = ":memory:",
        *,
        embedding_dimension: int | None = None,
        auto_migrate: bool = True,
    ) -> None:
        self._path = str(path)
        self._embedding_dimension = embedding_dimension
        self._lock = threading.RLock()
        self._conn = sqlite3.connect(self._path, check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        self._conn.execute("PRAGMA foreign_keys = ON")
        if auto_migrate:
            self.migrate()

    @property
    def embedding_dimension(self) -> int | None:
        return self._embedding_dimension

    def __enter__(self) -> SQLiteContextStore:
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.close()

    def close(self) -> None:
        with self._lock:
            if self._conn is not None:
                self._conn.close()
                self._conn = None

    def _require_conn(self) -> sqlite3.Connection:
        if self._conn is None:
            raise RuntimeError("SQLiteContextStore connection is closed")
        return self._conn

    def migrate(self) -> list[str]:
        """Provision SQLite tables/triggers and record packaged migration versions."""
        dim = self._embedding_dimension or DEFAULT_EMBEDDING_DIMENSION
        migrations = discover_migrations(embedding_dimension=dim)
        applied_now: list[str] = []
        with self._lock:
            conn = self._require_conn()
            conn.executescript(_SQLITE_SCHEMA)
            rows = conn.execute(
                "SELECT version, checksum FROM org_context_migrations ORDER BY version ASC"
            ).fetchall()
            existing = {str(r["version"]): str(r["checksum"]) for r in rows}
            now = _utc_now_iso()
            for mig in migrations:
                if mig.version in existing:
                    if existing[mig.version] != mig.checksum:
                        raise MigrationError(
                            f"Checksum mismatch for applied migration {mig.version} "
                            f"({mig.filename})"
                        )
                    continue
                conn.execute(
                    """
                    INSERT INTO org_context_migrations (version, name, checksum, applied_at)
                    VALUES (?, ?, ?, ?)
                    """,
                    (mig.version, mig.name, mig.checksum, now),
                )
                applied_now.append(mig.version)
            conn.commit()
        return applied_now

    def applied_migrations(self) -> list[str]:
        with self._lock:
            conn = self._require_conn()
            rows = conn.execute(
                "SELECT version FROM org_context_migrations ORDER BY version ASC"
            ).fetchall()
            return [str(r["version"]) for r in rows]

    def upsert_source(self, source: ContextSource) -> ContextSource:
        acl_scope = validate_acl_scope(source.acl_scope)
        namespace = validate_namespace(source.namespace)
        space_id, owner_principal, allowed_groups = validate_space_metadata(
            acl_scope=acl_scope,
            space_id=source.space_id,
            owner_principal=source.owner_principal,
            allowed_groups=source.allowed_groups,
        )
        if not source.id.strip():
            raise ValueError("source.id must not be empty")
        if not source.name.strip():
            raise ValueError("source.name must not be empty")
        if not source.source_type.strip():
            raise ValueError("source.source_type must not be empty")

        now = _utc_now_iso()
        with self._lock:
            conn = self._require_conn()
            conn.execute(
                """
                INSERT INTO context_sources (
                    id, name, source_type, uri, acl_scope, namespace,
                    space_id, owner_principal, allowed_groups,
                    metadata, created_at, updated_at
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT (id) DO UPDATE SET
                    name = excluded.name,
                    source_type = excluded.source_type,
                    uri = excluded.uri,
                    acl_scope = excluded.acl_scope,
                    namespace = excluded.namespace,
                    space_id = excluded.space_id,
                    owner_principal = excluded.owner_principal,
                    allowed_groups = excluded.allowed_groups,
                    metadata = excluded.metadata,
                    updated_at = excluded.updated_at
                """,
                (
                    source.id,
                    source.name,
                    source.source_type,
                    source.uri,
                    acl_scope,
                    namespace,
                    space_id,
                    owner_principal,
                    json.dumps(list(allowed_groups)),
                    json.dumps(source.metadata),
                    now,
                    now,
                ),
            )
            row = conn.execute(
                """
                SELECT id, name, source_type, uri, acl_scope, namespace,
                       space_id, owner_principal, allowed_groups,
                       metadata, created_at, updated_at
                FROM context_sources WHERE id = ?
                """,
                (source.id,),
            ).fetchone()
            conn.commit()
        return _sqlite_row_to_source(row)

    def get_source(self, source_id: str, *, acl: CallerACL) -> ContextSource | None:
        caller_acl = require_caller_acl(acl)
        if caller_acl.is_empty:
            return None
        clauses = ["id = ?"]
        params: list[Any] = [source_id]
        acl_clauses, acl_params = _sqlite_acl_clauses(caller_acl)
        clauses.extend(acl_clauses)
        params.extend(acl_params)

        sql = (
            "SELECT id, name, source_type, uri, acl_scope, namespace, "
            "space_id, owner_principal, allowed_groups, metadata, created_at, updated_at "
            f"FROM context_sources WHERE {' AND '.join(clauses)}"
        )
        with self._lock:
            conn = self._require_conn()
            row = conn.execute(sql, tuple(params)).fetchone()
        if row is None:
            return None
        src = _sqlite_row_to_source(row)
        _assert_source_acl(src, caller_acl)
        return src

    def list_sources(
        self,
        *,
        acl: CallerACL,
        source_type: str | None = None,
    ) -> list[ContextSource]:
        caller_acl = require_caller_acl(acl)
        if caller_acl.is_empty:
            return []
        clauses, params = _sqlite_acl_clauses(caller_acl)
        if source_type is not None:
            clauses.append("source_type = ?")
            params.append(source_type)

        sql = (
            "SELECT id, name, source_type, uri, acl_scope, namespace, "
            "space_id, owner_principal, allowed_groups, metadata, created_at, updated_at "
            f"FROM context_sources WHERE {' AND '.join(clauses)} ORDER BY id ASC"
        )
        with self._lock:
            conn = self._require_conn()
            rows = conn.execute(sql, tuple(params)).fetchall()
        sources = [_sqlite_row_to_source(r) for r in rows]
        for src in sources:
            _assert_source_acl(src, caller_acl)
        return sources

    def upsert_document(self, document: ContextDocument) -> ContextDocument:
        acl_scope = validate_acl_scope(document.acl_scope)
        namespace = validate_namespace(document.namespace)
        space_id, owner_principal, allowed_groups = validate_space_metadata(
            acl_scope=acl_scope,
            space_id=document.space_id,
            owner_principal=document.owner_principal,
            allowed_groups=document.allowed_groups,
        )
        if not document.id.strip():
            raise ValueError("document.id must not be empty")
        if not document.source_id.strip():
            raise ValueError("document.source_id must not be empty")
        if not document.external_id.strip():
            raise ValueError("document.external_id must not be empty")

        now = _utc_now_iso()
        with self._lock:
            conn = self._require_conn()
            conn.execute(
                """
                INSERT INTO context_documents (
                    id, source_id, external_id, title, uri, content_hash,
                    acl_scope, namespace, space_id, owner_principal, allowed_groups,
                    metadata, created_at, updated_at
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT (id) DO UPDATE SET
                    source_id = excluded.source_id,
                    external_id = excluded.external_id,
                    title = excluded.title,
                    uri = excluded.uri,
                    content_hash = excluded.content_hash,
                    acl_scope = excluded.acl_scope,
                    namespace = excluded.namespace,
                    space_id = excluded.space_id,
                    owner_principal = excluded.owner_principal,
                    allowed_groups = excluded.allowed_groups,
                    metadata = excluded.metadata,
                    updated_at = excluded.updated_at
                """,
                (
                    document.id,
                    document.source_id,
                    document.external_id,
                    document.title,
                    document.uri,
                    document.content_hash,
                    acl_scope,
                    namespace,
                    space_id,
                    owner_principal,
                    json.dumps(list(allowed_groups)),
                    json.dumps(document.metadata),
                    now,
                    now,
                ),
            )
            row = conn.execute(
                """
                SELECT id, source_id, external_id, title, uri, content_hash,
                       acl_scope, namespace, space_id, owner_principal, allowed_groups,
                       metadata, created_at, updated_at
                FROM context_documents WHERE id = ?
                """,
                (document.id,),
            ).fetchone()
            conn.commit()
        return _sqlite_row_to_document(row)

    def get_document(self, document_id: str, *, acl: CallerACL) -> ContextDocument | None:
        caller_acl = require_caller_acl(acl)
        if caller_acl.is_empty:
            return None
        clauses = ["id = ?"]
        params: list[Any] = [document_id]
        acl_clauses, acl_params = _sqlite_acl_clauses(caller_acl)
        clauses.extend(acl_clauses)
        params.extend(acl_params)

        sql = (
            "SELECT id, source_id, external_id, title, uri, content_hash, "
            "acl_scope, namespace, space_id, owner_principal, allowed_groups, "
            "metadata, created_at, updated_at "
            f"FROM context_documents WHERE {' AND '.join(clauses)}"
        )
        with self._lock:
            conn = self._require_conn()
            row = conn.execute(sql, tuple(params)).fetchone()
        if row is None:
            return None
        doc = _sqlite_row_to_document(row)
        _assert_document_acl(doc, caller_acl)
        return doc

    def get_document_by_external_id(
        self,
        source_id: str,
        external_id: str,
        *,
        acl: CallerACL,
    ) -> ContextDocument | None:
        caller_acl = require_caller_acl(acl)
        if caller_acl.is_empty:
            return None
        clauses = ["source_id = ?", "external_id = ?"]
        params: list[Any] = [source_id, external_id]
        acl_clauses, acl_params = _sqlite_acl_clauses(caller_acl)
        clauses.extend(acl_clauses)
        params.extend(acl_params)

        sql = (
            "SELECT id, source_id, external_id, title, uri, content_hash, "
            "acl_scope, namespace, space_id, owner_principal, allowed_groups, "
            "metadata, created_at, updated_at "
            f"FROM context_documents WHERE {' AND '.join(clauses)}"
        )
        with self._lock:
            conn = self._require_conn()
            row = conn.execute(sql, tuple(params)).fetchone()
        if row is None:
            return None
        doc = _sqlite_row_to_document(row)
        _assert_document_acl(doc, caller_acl)
        return doc

    def list_documents(
        self,
        *,
        acl: CallerACL,
        source_id: str | None = None,
        limit: int | None = None,
    ) -> list[ContextDocument]:
        caller_acl = require_caller_acl(acl)
        if caller_acl.is_empty or (limit is not None and limit <= 0):
            return []
        clauses, params = _sqlite_acl_clauses(caller_acl)
        if source_id is not None:
            clauses.append("source_id = ?")
            params.append(source_id)

        sql = (
            "SELECT id, source_id, external_id, title, uri, content_hash, "
            "acl_scope, namespace, space_id, owner_principal, allowed_groups, "
            "metadata, created_at, updated_at "
            f"FROM context_documents WHERE {' AND '.join(clauses)} "
            "ORDER BY external_id ASC, id ASC"
        )
        if limit is not None:
            sql += " LIMIT ?"
            params.append(int(limit))
        with self._lock:
            conn = self._require_conn()
            rows = conn.execute(sql, tuple(params)).fetchall()
        docs = [_sqlite_row_to_document(r) for r in rows]
        for doc in docs:
            _assert_document_acl(doc, caller_acl)
        return docs

    def delete_document(self, document_id: str, *, acl: CallerACL) -> bool:
        caller_acl = require_caller_acl(acl)
        if caller_acl.is_empty:
            return False
        clauses = ["id = ?"]
        params: list[Any] = [document_id]
        acl_clauses, acl_params = _sqlite_acl_clauses(caller_acl)
        clauses.extend(acl_clauses)
        params.extend(acl_params)

        with self._lock:
            conn = self._require_conn()
            cur = conn.execute(
                f"DELETE FROM context_documents WHERE {' AND '.join(clauses)}",
                tuple(params),
            )
            deleted = cur.rowcount > 0
            conn.commit()
        return deleted

    def sync_space_acl(
        self,
        *,
        source_id: str,
        space_id: str,
        owner_principal: str = "",
        allowed_groups: Sequence[str] = (),
        namespace: str = DEFAULT_NAMESPACE,
    ) -> int:
        norm_ns = validate_namespace(namespace)
        norm_space = validate_space_id(space_id)
        acl_scope = space_scope(norm_space)
        norm_space, norm_owner, norm_groups = validate_space_metadata(
            acl_scope=acl_scope,
            space_id=norm_space,
            owner_principal=owner_principal,
            allowed_groups=allowed_groups,
        )
        groups_json = json.dumps(list(norm_groups))
        now = _utc_now_iso()
        with self._lock:
            conn = self._require_conn()
            cur = conn.execute(
                """
                UPDATE context_documents
                SET owner_principal = ?,
                    allowed_groups = ?,
                    namespace = ?,
                    updated_at = ?
                WHERE source_id = ?
                  AND space_id = ?
                  AND acl_scope = ?
                  AND (
                      owner_principal <> ?
                      OR allowed_groups <> ?
                      OR namespace <> ?
                  )
                """,
                (
                    norm_owner,
                    groups_json,
                    norm_ns,
                    now,
                    source_id,
                    norm_space,
                    acl_scope,
                    norm_owner,
                    groups_json,
                    norm_ns,
                ),
            )
            updated_docs = cur.rowcount
            conn.execute(
                """
                UPDATE context_chunks
                SET owner_principal = ?,
                    allowed_groups = ?,
                    namespace = ?,
                    updated_at = ?
                WHERE source_id = ?
                  AND space_id = ?
                  AND acl_scope = ?
                  AND (
                      owner_principal <> ?
                      OR allowed_groups <> ?
                      OR namespace <> ?
                  )
                """,
                (
                    norm_owner,
                    groups_json,
                    norm_ns,
                    now,
                    source_id,
                    norm_space,
                    acl_scope,
                    norm_owner,
                    groups_json,
                    norm_ns,
                ),
            )
            conn.commit()
        return int(updated_docs)

    def upsert_chunks(
        self,
        document_id: str,
        chunks: Sequence[ChunkInput],
        *,
        replace_existing: bool = False,
    ) -> list[ContextChunk]:
        now = _utc_now_iso()
        with self._lock:
            conn = self._require_conn()
            try:
                doc_row = conn.execute(
                    """
                    SELECT id, source_id, title, uri, acl_scope, namespace,
                           space_id, owner_principal, allowed_groups
                    FROM context_documents WHERE id = ?
                    """,
                    (document_id,),
                ).fetchone()
                if doc_row is None:
                    raise KeyError(f"Document {document_id!r} does not exist")

                source_id = str(doc_row["source_id"])
                doc_title = str(doc_row["title"])
                doc_uri = str(doc_row["uri"])
                doc_acl = validate_acl_scope(str(doc_row["acl_scope"]))
                doc_ns = validate_namespace(str(doc_row["namespace"]))
                doc_space = str(doc_row["space_id"])
                doc_owner = str(doc_row["owner_principal"])
                doc_groups = _parse_allowed_groups(doc_row["allowed_groups"])

                if replace_existing:
                    conn.execute(
                        "DELETE FROM context_chunks WHERE document_id = ?",
                        (document_id,),
                    )

                persisted: list[ContextChunk] = []
                for item in chunks:
                    if item.chunk_index < 0:
                        raise ValueError(f"chunk_index must be >= 0, got {item.chunk_index}")
                    if item.token_count < 0:
                        raise ValueError(f"token_count must be >= 0, got {item.token_count}")
                    chunk_id = item.id or f"{document_id}::chunk-{item.chunk_index}"
                    chunk_acl = (
                        validate_acl_scope(item.acl_scope)
                        if item.acl_scope is not None
                        else doc_acl
                    )
                    chunk_ns = (
                        validate_namespace(item.namespace)
                        if item.namespace is not None
                        else doc_ns
                    )
                    chunk_space, chunk_owner, chunk_groups = validate_space_metadata(
                        acl_scope=chunk_acl,
                        space_id=item.space_id if item.space_id is not None else doc_space,
                        owner_principal=(
                            item.owner_principal
                            if item.owner_principal is not None
                            else doc_owner
                        ),
                        allowed_groups=(
                            item.allowed_groups
                            if item.allowed_groups is not None
                            else doc_groups
                        ),
                    )
                    embedding_json: str | None = None
                    if item.embedding is not None:
                        validated_vec = validate_embedding(
                            item.embedding,
                            expected_dimension=self._embedding_dimension,
                        )
                        embedding_json = json.dumps(list(validated_vec))

                    conn.execute(
                        """
                        INSERT INTO context_chunks (
                            id, document_id, source_id, chunk_index, content,
                            token_count, acl_scope, namespace,
                            space_id, owner_principal, allowed_groups,
                            embedding_json, metadata, created_at, updated_at
                        )
                        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                        ON CONFLICT (id) DO UPDATE SET
                            document_id = excluded.document_id,
                            source_id = excluded.source_id,
                            chunk_index = excluded.chunk_index,
                            content = excluded.content,
                            token_count = excluded.token_count,
                            acl_scope = excluded.acl_scope,
                            namespace = excluded.namespace,
                            space_id = excluded.space_id,
                            owner_principal = excluded.owner_principal,
                            allowed_groups = excluded.allowed_groups,
                            embedding_json = excluded.embedding_json,
                            metadata = excluded.metadata,
                            updated_at = excluded.updated_at
                        """,
                        (
                            chunk_id,
                            document_id,
                            source_id,
                            item.chunk_index,
                            item.content,
                            item.token_count,
                            chunk_acl,
                            chunk_ns,
                            chunk_space,
                            chunk_owner,
                            json.dumps(list(chunk_groups)),
                            embedding_json,
                            json.dumps(item.metadata),
                            now,
                            now,
                        ),
                    )
                    row = conn.execute(
                        """
                        SELECT id, document_id, source_id, chunk_index, content,
                               token_count, acl_scope, namespace,
                               space_id, owner_principal, allowed_groups,
                               embedding_json, metadata, created_at, updated_at
                        FROM context_chunks WHERE id = ?
                        """,
                        (chunk_id,),
                    ).fetchone()
                    persisted.append(_sqlite_row_to_chunk(row, title=doc_title, uri=doc_uri))
                conn.commit()
            except Exception:
                conn.rollback()
                raise
        return persisted

    def get_chunk(self, chunk_id: str, *, acl: CallerACL) -> ContextChunk | None:
        caller_acl = require_caller_acl(acl)
        if caller_acl.is_empty:
            return None
        clauses = ["c.id = ?"]
        params: list[Any] = [chunk_id]
        acl_clauses, acl_params = _sqlite_acl_clauses(caller_acl, table_alias="c.")
        clauses.extend(acl_clauses)
        params.extend(acl_params)

        sql = (
            "SELECT c.id, c.document_id, c.source_id, c.chunk_index, c.content, "
            "c.token_count, c.acl_scope, c.namespace, "
            "c.space_id, c.owner_principal, c.allowed_groups, "
            "c.embedding_json, c.metadata, c.created_at, c.updated_at, "
            "d.title AS doc_title, d.uri AS doc_uri "
            "FROM context_chunks c "
            "JOIN context_documents d ON d.id = c.document_id "
            f"WHERE {' AND '.join(clauses)}"
        )
        with self._lock:
            conn = self._require_conn()
            row = conn.execute(sql, tuple(params)).fetchone()
        if row is None:
            return None
        chunk = _sqlite_row_to_chunk(row, title=str(row["doc_title"]), uri=str(row["doc_uri"]))
        _assert_chunk_acl(chunk, caller_acl)
        return chunk

    def list_chunks(
        self,
        document_id: str,
        *,
        acl: CallerACL,
        limit: int | None = None,
    ) -> list[ContextChunk]:
        caller_acl = require_caller_acl(acl)
        if caller_acl.is_empty or (limit is not None and limit <= 0):
            return []
        clauses = ["c.document_id = ?"]
        params: list[Any] = [document_id]
        acl_clauses, acl_params = _sqlite_acl_clauses(caller_acl, table_alias="c.")
        clauses.extend(acl_clauses)
        params.extend(acl_params)

        sql = (
            "SELECT c.id, c.document_id, c.source_id, c.chunk_index, c.content, "
            "c.token_count, c.acl_scope, c.namespace, "
            "c.space_id, c.owner_principal, c.allowed_groups, "
            "c.embedding_json, c.metadata, c.created_at, c.updated_at, "
            "d.title AS doc_title, d.uri AS doc_uri "
            "FROM context_chunks c "
            "JOIN context_documents d ON d.id = c.document_id "
            f"WHERE {' AND '.join(clauses)} "
            "ORDER BY c.chunk_index ASC, c.id ASC"
        )
        if limit is not None:
            sql += " LIMIT ?"
            params.append(int(limit))
        with self._lock:
            conn = self._require_conn()
            rows = conn.execute(sql, tuple(params)).fetchall()
        chunks: list[ContextChunk] = []
        for row in rows:
            chunk = _sqlite_row_to_chunk(
                row,
                title=str(row["doc_title"]),
                uri=str(row["doc_uri"]),
            )
            _assert_chunk_acl(chunk, caller_acl)
            chunks.append(chunk)
        return chunks

    def vector_search(
        self,
        query_embedding: Sequence[float],
        *,
        acl: CallerACL,
        limit: int = 20,
        source_ids: Sequence[str] | None = None,
    ) -> list[RankedChunk]:
        caller_acl = require_caller_acl(acl)
        if caller_acl.is_empty or limit <= 0:
            return []
        norm_sources = _normalize_source_ids(source_ids)
        if norm_sources is not None and not norm_sources:
            return []

        query_vec = validate_embedding(
            query_embedding,
            expected_dimension=self._embedding_dimension,
        )

        clauses = ["c.embedding_json IS NOT NULL"]
        params: list[Any] = []
        acl_clauses, acl_params = _sqlite_acl_clauses(caller_acl, table_alias="c.")
        clauses.extend(acl_clauses)
        params.extend(acl_params)
        if norm_sources is not None:
            clauses.append(f"c.source_id IN ({_placeholders(len(norm_sources))})")
            params.extend(norm_sources)

        sql = (
            "SELECT c.id, c.document_id, c.source_id, c.chunk_index, c.content, "
            "c.token_count, c.acl_scope, c.namespace, "
            "c.space_id, c.owner_principal, c.allowed_groups, "
            "c.embedding_json, c.metadata, c.created_at, c.updated_at, "
            "d.title AS doc_title, d.uri AS doc_uri "
            "FROM context_chunks c "
            "JOIN context_documents d ON d.id = c.document_id "
            f"WHERE {' AND '.join(clauses)}"
        )
        with self._lock:
            conn = self._require_conn()
            rows = conn.execute(sql, tuple(params)).fetchall()

        scored: list[tuple[float, ContextChunk]] = []
        for row in rows:
            chunk = _sqlite_row_to_chunk(
                row,
                title=str(row["doc_title"]),
                uri=str(row["doc_uri"]),
            )
            _assert_chunk_acl(chunk, caller_acl)
            if chunk.embedding is None:
                continue
            sim = cosine_similarity(query_vec, chunk.embedding)
            scored.append((sim, chunk))

        scored.sort(key=lambda pair: (-pair[0], pair[1].id))
        return [
            RankedChunk(chunk=chunk, score=score, rank=idx)
            for idx, (score, chunk) in enumerate(scored[:limit], start=1)
        ]

    def fts_search(
        self,
        query_text: str,
        *,
        acl: CallerACL,
        limit: int = 20,
        source_ids: Sequence[str] | None = None,
    ) -> list[RankedChunk]:
        caller_acl = require_caller_acl(acl)
        if caller_acl.is_empty or limit <= 0 or not query_text.strip():
            return []
        norm_sources = _normalize_source_ids(source_ids)
        if norm_sources is not None and not norm_sources:
            return []

        fts_query = _build_fts5_query(query_text)
        if not fts_query:
            return []

        clauses = ["context_chunks_fts MATCH ?"]
        params: list[Any] = [fts_query]
        acl_clauses, acl_params = _sqlite_acl_clauses(caller_acl, table_alias="c.")
        clauses.extend(acl_clauses)
        params.extend(acl_params)
        if norm_sources is not None:
            clauses.append(f"c.source_id IN ({_placeholders(len(norm_sources))})")
            params.extend(norm_sources)
        params.append(int(limit))

        sql = (
            "SELECT c.id, c.document_id, c.source_id, c.chunk_index, c.content, "
            "c.token_count, c.acl_scope, c.namespace, "
            "c.space_id, c.owner_principal, c.allowed_groups, "
            "c.embedding_json, c.metadata, c.created_at, c.updated_at, "
            "d.title AS doc_title, d.uri AS doc_uri, "
            "(-bm25(context_chunks_fts)) AS score "
            "FROM context_chunks_fts "
            "JOIN context_chunks c ON c.id = context_chunks_fts.chunk_id "
            "JOIN context_documents d ON d.id = c.document_id "
            f"WHERE {' AND '.join(clauses)} "
            "ORDER BY score DESC, c.id ASC "
            "LIMIT ?"
        )
        with self._lock:
            conn = self._require_conn()
            rows = conn.execute(sql, tuple(params)).fetchall()

        results: list[RankedChunk] = []
        for idx, row in enumerate(rows, start=1):
            chunk = _sqlite_row_to_chunk(
                row,
                title=str(row["doc_title"]),
                uri=str(row["doc_uri"]),
            )
            _assert_chunk_acl(chunk, caller_acl)
            results.append(RankedChunk(chunk=chunk, score=float(row["score"]), rank=idx))
        return results


def open_store(
    database_url: str | None = None,
    *,
    sqlite_path: str | Path | None = None,
    embedding_dimension: int | None = None,
    auto_migrate: bool = True,
    env: Mapping[str, str] | None = None,
    connect_fn: Callable[[str], Any] | None = None,
) -> PostgresContextStore | SQLiteContextStore:
    """Open the CNPG PostgreSQL store when ``ORG_CONTEXT_DATABASE_URL`` is set,
    or transparently fall back to ``SQLiteContextStore`` when unset.
    """
    env_map = os.environ if env is None else env
    resolved_url = (
        database_url.strip()
        if database_url is not None
        else env_map.get(ENV_DATABASE_URL, "").strip()
    )

    if not resolved_url:
        resolved_path: str | Path = (
            sqlite_path
            if sqlite_path is not None
            else env_map.get(ENV_SQLITE_PATH, ":memory:").strip() or ":memory:"
        )
        return SQLiteContextStore(
            path=resolved_path,
            embedding_dimension=embedding_dimension,
            auto_migrate=auto_migrate,
        )

    if resolved_url.startswith("sqlite://"):
        raw_path = resolved_url[len("sqlite://") :]
        if raw_path in ("", "/:memory:", ":memory:"):
            resolved_sqlite = ":memory:"
        elif raw_path.startswith("/"):
            resolved_sqlite = raw_path[1:] if raw_path.startswith("//") else raw_path
        else:
            resolved_sqlite = raw_path
        return SQLiteContextStore(
            path=resolved_sqlite,
            embedding_dimension=embedding_dimension,
            auto_migrate=auto_migrate,
        )

    if resolved_url.startswith(("postgres://", "postgresql://")):
        return PostgresContextStore(
            database_url=resolved_url,
            embedding_dimension=(
                embedding_dimension
                if embedding_dimension is not None
                else DEFAULT_EMBEDDING_DIMENSION
            ),
            auto_migrate=auto_migrate,
            connect_fn=connect_fn,
        )

    raise ValueError(
        f"Unsupported database URL scheme in {resolved_url!r}: "
        "expected postgres://, postgresql://, sqlite://, or unset"
    )


def _placeholders(count: int) -> str:
    return ", ".join("?" for _ in range(count))


def _pg_acl_clauses(
    caller_acl: CallerACL,
    *,
    table_alias: str = "",
) -> tuple[list[str], list[Any]]:
    a = table_alias
    scopes = list(caller_acl.sorted_scopes())
    space_ids = caller_acl.sorted_space_ids()
    groups = list(caller_acl.sorted_groups())

    branches: list[str] = []
    params: list[Any] = []

    # 1. Non-space organizational records (Git repos, specs, ADRs, runbooks).
    if scopes and space_ids is None:
        branches.append(f"({a}space_id = '' AND {a}acl_scope = ANY(%s))")
        params.append(scopes)

    # 2. OpenCloud/WebDAV Space records filtered strictly by verified principal & groups.
    if caller_acl.has_space_identity and (space_ids is None or len(space_ids) > 0):
        id_parts: list[str] = []
        id_params: list[Any] = []
        if caller_acl.principal:
            id_parts.append(f"({a}owner_principal <> '' AND {a}owner_principal = %s)")
            id_params.append(caller_acl.principal)
        if groups:
            id_parts.append(f"({a}allowed_groups && %s::text[])")
            id_params.append(groups)
        identity_expr = " OR ".join(id_parts)
        if space_ids is not None:
            branches.append(f"({a}space_id = ANY(%s) AND ({identity_expr}))")
            params.append(list(space_ids))
            params.extend(id_params)
        else:
            branches.append(f"({a}space_id <> '' AND ({identity_expr}))")
            params.extend(id_params)

    if not branches:
        clauses = ["1 = 0"]
    elif len(branches) == 1:
        clauses = [branches[0]]
    else:
        clauses = [f"({' OR '.join(branches)})"]

    namespaces = caller_acl.sorted_namespaces()
    if namespaces is not None:
        clauses.append(f"{a}namespace = ANY(%s)")
        params.append(list(namespaces))
    return clauses, params


def _sqlite_acl_clauses(
    caller_acl: CallerACL,
    *,
    table_alias: str = "",
) -> tuple[list[str], list[Any]]:
    a = table_alias
    scopes = caller_acl.sorted_scopes()
    space_ids = caller_acl.sorted_space_ids()
    groups = caller_acl.sorted_groups()

    branches: list[str] = []
    params: list[Any] = []

    if scopes and space_ids is None:
        branches.append(f"({a}space_id = '' AND {a}acl_scope IN ({_placeholders(len(scopes))}))")
        params.extend(scopes)

    if caller_acl.has_space_identity and (space_ids is None or len(space_ids) > 0):
        id_parts: list[str] = []
        id_params: list[Any] = []
        if caller_acl.principal:
            id_parts.append(f"({a}owner_principal <> '' AND {a}owner_principal = ?)")
            id_params.append(caller_acl.principal)
        if groups:
            id_parts.append(
                f"EXISTS (SELECT 1 FROM json_each({a}allowed_groups) "
                f"WHERE value IN ({_placeholders(len(groups))}))"
            )
            id_params.extend(groups)
        identity_expr = " OR ".join(id_parts)
        if space_ids is not None:
            branches.append(
                f"({a}space_id IN ({_placeholders(len(space_ids))}) AND ({identity_expr}))"
            )
            params.extend(space_ids)
            params.extend(id_params)
        else:
            branches.append(f"({a}space_id <> '' AND ({identity_expr}))")
            params.extend(id_params)

    if not branches:
        clauses = ["1 = 0"]
    elif len(branches) == 1:
        clauses = [branches[0]]
    else:
        clauses = [f"({' OR '.join(branches)})"]

    namespaces = caller_acl.sorted_namespaces()
    if namespaces is not None:
        clauses.append(f"{a}namespace IN ({_placeholders(len(namespaces))})")
        params.extend(namespaces)
    return clauses, params


def _row_to_source(row: Sequence[Any]) -> ContextSource:
    space_id = str(row[9]) if len(row) > 9 else ""
    owner_principal = str(row[10]) if len(row) > 10 else ""
    allowed_groups = _parse_allowed_groups(row[11]) if len(row) > 11 else ()
    return ContextSource(
        id=str(row[0]),
        name=str(row[1]),
        source_type=str(row[2]),
        uri=str(row[3]),
        acl_scope=str(row[4]),
        namespace=str(row[5]),
        space_id=space_id,
        owner_principal=owner_principal,
        allowed_groups=allowed_groups,
        metadata=_parse_metadata(row[6]),
        created_at=_parse_timestamp(row[7]),
        updated_at=_parse_timestamp(row[8]),
    )


def _row_to_document(row: Sequence[Any]) -> ContextDocument:
    space_id = str(row[11]) if len(row) > 11 else ""
    owner_principal = str(row[12]) if len(row) > 12 else ""
    allowed_groups = _parse_allowed_groups(row[13]) if len(row) > 13 else ()
    return ContextDocument(
        id=str(row[0]),
        source_id=str(row[1]),
        external_id=str(row[2]),
        title=str(row[3]),
        uri=str(row[4]),
        content_hash=str(row[5]),
        acl_scope=str(row[6]),
        namespace=str(row[7]),
        space_id=space_id,
        owner_principal=owner_principal,
        allowed_groups=allowed_groups,
        metadata=_parse_metadata(row[8]),
        created_at=_parse_timestamp(row[9]),
        updated_at=_parse_timestamp(row[10]),
    )


def _row_to_chunk(row: Sequence[Any], *, title: str, uri: str) -> ContextChunk:
    space_id = str(row[12]) if len(row) > 12 else ""
    owner_principal = str(row[13]) if len(row) > 13 else ""
    allowed_groups = _parse_allowed_groups(row[14]) if len(row) > 14 else ()
    return ContextChunk(
        id=str(row[0]),
        document_id=str(row[1]),
        source_id=str(row[2]),
        chunk_index=int(row[3]),
        content=str(row[4]),
        token_count=int(row[5]),
        acl_scope=str(row[6]),
        namespace=str(row[7]),
        embedding=parse_pgvector(row[8]),
        metadata=_parse_metadata(row[9]),
        title=str(title),
        uri=str(uri),
        space_id=space_id,
        owner_principal=owner_principal,
        allowed_groups=allowed_groups,
        created_at=_parse_timestamp(row[10]),
        updated_at=_parse_timestamp(row[11]),
    )


def _pg_joined_row_to_chunk(row: Sequence[Any]) -> ContextChunk:
    if len(row) >= 17:
        return _row_to_chunk(row[:15], title=str(row[15]), uri=str(row[16]))
    return _row_to_chunk(row[:12], title=str(row[12]), uri=str(row[13]))


def _pg_scored_row_to_chunk(row: Sequence[Any]) -> tuple[ContextChunk, float]:
    if len(row) >= 18:
        return _row_to_chunk(row[:15], title=str(row[15]), uri=str(row[16])), float(row[17])
    return _row_to_chunk(row[:12], title=str(row[12]), uri=str(row[13])), float(row[14])


def _sqlite_row_to_source(row: sqlite3.Row) -> ContextSource:
    return ContextSource(
        id=str(row["id"]),
        name=str(row["name"]),
        source_type=str(row["source_type"]),
        uri=str(row["uri"]),
        acl_scope=str(row["acl_scope"]),
        namespace=str(row["namespace"]),
        space_id=str(row["space_id"]),
        owner_principal=str(row["owner_principal"]),
        allowed_groups=_parse_allowed_groups(row["allowed_groups"]),
        metadata=_parse_metadata(row["metadata"]),
        created_at=_parse_timestamp(row["created_at"]),
        updated_at=_parse_timestamp(row["updated_at"]),
    )


def _sqlite_row_to_document(row: sqlite3.Row) -> ContextDocument:
    return ContextDocument(
        id=str(row["id"]),
        source_id=str(row["source_id"]),
        external_id=str(row["external_id"]),
        title=str(row["title"]),
        uri=str(row["uri"]),
        content_hash=str(row["content_hash"]),
        acl_scope=str(row["acl_scope"]),
        namespace=str(row["namespace"]),
        space_id=str(row["space_id"]),
        owner_principal=str(row["owner_principal"]),
        allowed_groups=_parse_allowed_groups(row["allowed_groups"]),
        metadata=_parse_metadata(row["metadata"]),
        created_at=_parse_timestamp(row["created_at"]),
        updated_at=_parse_timestamp(row["updated_at"]),
    )


def _sqlite_row_to_chunk(row: sqlite3.Row, *, title: str, uri: str) -> ContextChunk:
    raw_emb = row["embedding_json"]
    embedding: tuple[float, ...] | None = None
    if raw_emb is not None:
        parsed = json.loads(raw_emb)
        embedding = tuple(float(v) for v in parsed)
    return ContextChunk(
        id=str(row["id"]),
        document_id=str(row["document_id"]),
        source_id=str(row["source_id"]),
        chunk_index=int(row["chunk_index"]),
        content=str(row["content"]),
        token_count=int(row["token_count"]),
        acl_scope=str(row["acl_scope"]),
        namespace=str(row["namespace"]),
        space_id=str(row["space_id"]),
        owner_principal=str(row["owner_principal"]),
        allowed_groups=_parse_allowed_groups(row["allowed_groups"]),
        embedding=embedding,
        metadata=_parse_metadata(row["metadata"]),
        title=title,
        uri=uri,
        created_at=_parse_timestamp(row["created_at"]),
        updated_at=_parse_timestamp(row["updated_at"]),
    )
