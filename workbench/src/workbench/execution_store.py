"""CNPG PostgreSQL execution & delivery state store with SQLite test/dev fallback.

Persists live execution and delivery state across restarts:
- ``deliveries``: merged PR deliveries attributed to stories via
  ``sortie/<change>--<story>`` branches or ``Story: <change>/<story>`` trailers
- ``attention_items``: unified ranked human-attention store combining projected
  ``planlib next`` backlog items with runtime Hatchet HITL gates, ``ops-triage``
  Incident Briefs, ``release-steward`` promotions, and ``arch-boundary`` proposals
- ``workstreams``: live runtime workstream records
- ``forge_sync_state`` & ``forge_webhook_events``: incremental cursor-backed
  poll sync state and idempotent webhook replay deduplication
- ``ao_goals`` & ``ao_gate_audit``: operator goals and audited HITL resolutions

Authoritative story approvals remain signed Git commits in the spec store
(``plan-decisions-in-git``); items with ``decision_mode="signed_git"`` are
strictly read-only/handoff-only and enforced both in application logic and via a
database-level CHECK constraint.
"""

from __future__ import annotations

import json
import re
import sqlite3
import threading
import time
import uuid
from dataclasses import dataclass
from importlib import resources
from pathlib import Path
from typing import Any, Callable
from urllib.parse import unquote, urlparse

from .escalations import normalize_severity
from .plan_overlay import decide_command

RUNTIME_ATTENTION_KINDS = (
    "hitl_gate",
    "arch_boundary",
    "release_promotion",
    "incident_brief",
    "escalation",
)
BACKLOG_ATTENTION_KINDS = (
    "needs_breakdown",
    "draft_approval_batch",
    "operator_task",
    "metal_task",
    "unattached_change",
    "goals_drift",
)
ATTENTION_KINDS = RUNTIME_ATTENTION_KINDS + BACKLOG_ATTENTION_KINDS
DECISION_MODES = ("runtime_hitl", "signed_git", "informational")
GOAL_STATUSES = ("active", "paused", "completed", "cancelled")
WORKSTREAM_STATUSES = ("queued", "running", "waiting_hitl", "completed", "failed", "cancelled")
INTERACTIVE_SESSION_STATUSES = ("creating", "running", "hibernated", "resuming", "stopped", "failed")
INTERACTIVE_GRANT_KINDS = ("scope", "path", "permission")
DELIVERY_ATTRIBUTIONS = ("branch", "trailer", "delivered_by")
DELIVERY_SOURCES = ("webhook", "poll")
FORGE_KINDS = ("github", "forgejo")

SEVERITY_RANK = {"critical": 0, "high": 1, "medium": 2, "low": 3}
KIND_RANK = {
    "incident_brief": 0,
    "escalation": 0,
    "hitl_gate": 1,
    "release_promotion": 2,
    "arch_boundary": 3,
    "goals_drift": 4,
    "draft_approval_batch": 5,
    "needs_breakdown": 6,
    "operator_task": 7,
    "metal_task": 8,
    "unattached_change": 9,
}

REQUIRED_TABLES = ("deliveries", "attention_items", "workstreams", "forge_sync_state", "interactive_sessions")


class ExecutionStoreError(Exception):
    """Domain error surfaced as a structured HTTP error by routes."""

    def __init__(self, status: int, code: str, message: str, *, extra: dict[str, Any] | None = None):
        super().__init__(message)
        self.status = status
        self.code = code
        self.message = message
        self.extra = dict(extra or {})


def rank_attention_items(items: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Deterministically rank unified runtime + backlog attention items.

    Order:
    1. Pending items before resolved/approved/rejected items.
    2. Highest severity first (critical -> high -> medium -> low).
    3. Most urgent kind first (runtime incidents/gates/promotions/boundaries,
       then goals drift, unblocked draft approval batches, needs_breakdown,
       operator tasks, metal tasks, unattached changes).
    4. Oldest ``created_at`` first.
    5. Stable lexicographic ``id`` tie-breaker.
    """
    return sorted(
        items,
        key=lambda item: (
            0 if item.get("status", "pending") == "pending" else 1,
            SEVERITY_RANK.get(normalize_severity(item.get("severity")), 9),
            KIND_RANK.get(str(item.get("kind") or "").lower(), 20),
            float(item.get("created_at") or 0.0),
            str(item.get("id") or ""),
        ),
    )


@dataclass(frozen=True)
class Migration:
    version: int
    name: str
    dialect: str
    sql: str


def load_migrations(dialect: str) -> list[Migration]:
    """Load versioned SQL migrations for ``postgres`` or ``sqlite``."""
    if dialect not in ("postgres", "sqlite"):
        raise ValueError(f"unsupported SQL dialect: {dialect!r}")
    root = resources.files("workbench").joinpath("execution_sql").joinpath(dialect)
    out: list[Migration] = []
    for entry in root.iterdir():
        m = re.match(r"^(\d+)_(.+)\.sql$", entry.name)
        if m:
            out.append(Migration(int(m.group(1)), entry.name, dialect, entry.read_text(encoding="utf-8")))
    return sorted(out, key=lambda item: item.version)


def split_sql_statements(sql: str) -> list[str]:
    """Split a migration script into top-level SQL statements."""
    lines = [ln for ln in sql.splitlines() if not ln.strip().startswith("--")]
    cleaned = "\n".join(lines)
    stmts: list[str] = []
    buf: list[str] = []
    in_single = False
    i = 0
    while i < len(cleaned):
        ch = cleaned[i]
        if ch == "'" and (i + 1 < len(cleaned) and cleaned[i + 1] == "'") and in_single:
            buf.append("''")
            i += 2
            continue
        if ch == "'":
            in_single = not in_single
            buf.append(ch)
        elif ch == ";" and not in_single:
            stmt = "".join(buf).strip()
            if stmt:
                stmts.append(stmt)
            buf = []
        else:
            buf.append(ch)
        i += 1
    tail = "".join(buf).strip()
    if tail:
        stmts.append(tail)
    return stmts


def _to_pg_placeholders(sql: str) -> str:
    """Convert ``?`` positional placeholders (outside single-quoted literals) to ``%s``."""
    out: list[str] = []
    in_single = False
    i = 0
    while i < len(sql):
        ch = sql[i]
        if ch == "'" and in_single and i + 1 < len(sql) and sql[i + 1] == "'":
            out.append("''")
            i += 2
            continue
        if ch == "'":
            in_single = not in_single
            out.append(ch)
        elif ch == "?" and not in_single:
            out.append("%s")
        else:
            out.append(ch)
        i += 1
    return "".join(out)


def parse_database_url(database_url: str, fallback_path: Path | None = None) -> tuple[str, str]:
    """Return ``(dialect, target)`` for ``WORKBENCH_DATABASE_URL`` or SQLite fallback."""
    url = (database_url or "").strip()
    if not url:
        if fallback_path is None:
            return "sqlite", ":memory:"
        return "sqlite", str(Path(fallback_path))
    if url.startswith(("postgresql://", "postgres://")):
        return "postgres", url
    if url.startswith("sqlite:///"):
        raw = unquote(url[len("sqlite:///"):])
        if raw == ":memory:":
            return "sqlite", ":memory:"
        # sqlite:////abs/path -> /abs/path; sqlite:///rel/path -> rel/path
        return "sqlite", raw
    if url.startswith("sqlite://"):
        parsed = urlparse(url)
        path = unquote(parsed.path or "")
        return "sqlite", path or ":memory:"
    raise ValueError(f"unsupported database URL scheme: {url!r}")


def _parse_json_obj(raw: Any) -> dict[str, Any]:
    if isinstance(raw, dict):
        return dict(raw)
    if isinstance(raw, str):
        try:
            parsed = json.loads(raw)
            return parsed if isinstance(parsed, dict) else {}
        except ValueError:
            return {}
    return {}


def _parse_json_list(raw: Any) -> list[Any]:
    if isinstance(raw, list):
        return list(raw)
    if isinstance(raw, str):
        try:
            parsed = json.loads(raw)
            return parsed if isinstance(parsed, list) else []
        except ValueError:
            return []
    return []


def _delivery_row(row: dict[str, Any]) -> dict[str, Any]:
    return {
        "id": row["id"],
        "project": row["project"],
        "plan_key": row["plan_key"],
        "change": row["change_name"],
        "story": row["story_id"],
        "forge_kind": row["forge_kind"],
        "repository": row["repository"],
        "pr_number": int(row["pr_number"]),
        "pr_ref": row["pr_ref"],
        "pr_url": row["pr_url"],
        "pr_title": row["pr_title"],
        "head_branch": row["head_branch"],
        "merge_commit_sha": row["merge_commit_sha"],
        "attribution": row["attribution"],
        "source": row["source"],
        "delivery_id": row["delivery_id"] or None,
        "merged_at": row["merged_at"] or None,
        "recorded_at": float(row["recorded_at"]),
        "metadata": _parse_json_obj(row["metadata_json"]),
    }


def _attention_row(row: dict[str, Any]) -> dict[str, Any]:
    return {
        "id": row["id"],
        "kind": row["kind"],
        "category": row["category"],
        "source": row["source"],
        "severity": row["severity"],
        "title": row["title"],
        "summary": row["summary"],
        "status": row["status"],
        "decision_mode": row["decision_mode"],
        "decision_command": row["decision_command"],
        "workstream_id": row["workstream_id"],
        "gate_id": row["gate_id"],
        "project": row["project"],
        "environment": row["environment"],
        "url": row["url"],
        "dedup_key": row["dedup_key"],
        "metadata": _parse_json_obj(row["metadata_json"]),
        "created_at": float(row["created_at"]),
        "updated_at": float(row["updated_at"]),
        "resolved_at": float(row["resolved_at"]) if row["resolved_at"] is not None else None,
        "resolved_by": row["resolved_by"] or None,
        "resolution": row["resolution"] or None,
        "resolution_reason": row["resolution_reason"] or None,
    }


def _workstream_row(row: dict[str, Any]) -> dict[str, Any]:
    return {
        "id": row["id"],
        "project": row["project"],
        "plan_key": row["plan_key"],
        "kind": row["kind"],
        "status": row["status"],
        "repository": row["repository"],
        "branch": row["branch"],
        "pr_ref": row["pr_ref"],
        "worker_host": row["worker_host"],
        "session_id": row["session_id"],
        "metadata": _parse_json_obj(row["metadata_json"]),
        "created_at": float(row["created_at"]),
        "updated_at": float(row["updated_at"]),
        "completed_at": float(row["completed_at"]) if row["completed_at"] is not None else None,
    }


def _sync_state_row(row: dict[str, Any]) -> dict[str, Any]:
    return {
        "forge_kind": row["forge_kind"],
        "repository": row["repository"],
        "cursor_updated_at": row["cursor_updated_at"] or "",
        "last_pr_number": int(row["last_pr_number"] or 0),
        "last_delivery_id": row["last_delivery_id"] or "",
        "last_webhook_at": float(row["last_webhook_at"]) if row["last_webhook_at"] is not None else None,
        "last_poll_at": float(row["last_poll_at"]) if row["last_poll_at"] is not None else None,
        "last_error": row["last_error"] or "",
        "synced_count": int(row["synced_count"] or 0),
        "updated_at": float(row["updated_at"]),
    }


def _goal_row(row: dict[str, Any]) -> dict[str, Any]:
    return {
        "id": row["id"],
        "title": row["title"],
        "description": row["description"],
        "status": row["status"],
        "priority": int(row["priority"]),
        "project": row["project"],
        "tags": _parse_json_list(row["tags_json"]),
        "created_by": row["created_by"],
        "created_at": float(row["created_at"]),
        "updated_at": float(row["updated_at"]),
        "status_reason": row["status_reason"],
    }


def _interactive_session_row(row: dict[str, Any]) -> dict[str, Any]:
    return {
        "id": row["id"],
        "owner_principal": row["owner_principal"],
        "owner_key": row["owner_key"],
        "owner_groups": _parse_json_list(row["owner_groups_json"]),
        "profile": row["profile"],
        "workclass": row["workclass"],
        "status": row["status"],
        "workspace_uri": row["workspace_uri"],
        "workspace_bindings": _parse_json_list(row["workspace_bindings_json"]),
        "model": row["model"],
        "provider": row["provider"],
        "nested": bool(row["nested"]),
        "backend": row["backend"],
        "worker_id": row["worker_id"],
        "hatchet_run_id": row["hatchet_run_id"],
        "sandbox_id": row["sandbox_id"],
        "broker_url": row["broker_url"],
        "acp_session_id": row["acp_session_id"],
        "checkpoint_ref": row["checkpoint_ref"],
        "capability_grant": _parse_json_obj(row["capability_grant_json"]),
        "idle_timeout_seconds": int(row["idle_timeout_seconds"]),
        "last_activity_at": float(row["last_activity_at"]),
        "hibernated_at": float(row["hibernated_at"]) if row["hibernated_at"] is not None else None,
        "created_at": float(row["created_at"]),
        "updated_at": float(row["updated_at"]),
        "stopped_at": float(row["stopped_at"]) if row["stopped_at"] is not None else None,
        "metadata": _parse_json_obj(row["metadata_json"]),
    }


def _interactive_grant_row(row: dict[str, Any]) -> dict[str, Any]:
    return {
        "id": row["id"],
        "session_id": row["session_id"],
        "grant_kind": row["grant_kind"],
        "target": row["target"],
        "granted_by": row["granted_by"],
        "reason": row["reason"],
        "expires_at": float(row["expires_at"]),
        "created_at": float(row["created_at"]),
        "revoked_at": float(row["revoked_at"]) if row["revoked_at"] is not None else None,
    }


def _interactive_event_row(row: dict[str, Any]) -> dict[str, Any]:
    return {
        "seq": int(row["seq"]),
        "session_id": row["session_id"],
        "event_type": row["event_type"],
        "payload": _parse_json_obj(row["payload_json"]),
        "created_at": float(row["created_at"]),
    }


def _provider_connection_row(row: dict[str, Any]) -> dict[str, Any]:
    return {
        "principal": row["principal"],
        "provider": row["provider"],
        "account": row["account"],
        "status": row["status"],
        "opt_in_autonomous": bool(row["opt_in_autonomous"]),
        "scopes": _parse_json_list(row["scopes_json"]),
        "connected_at": float(row["connected_at"]),
        "revoked_at": float(row["revoked_at"]) if row["revoked_at"] is not None else None,
        "updated_at": float(row["updated_at"]),
        "metadata": _parse_json_obj(row["metadata_json"]),
    }


def _default_pg_connect(dsn: str) -> Any:
    import psycopg
    from psycopg.rows import dict_row

    return psycopg.connect(dsn, row_factory=dict_row)


class ExecutionStore:
    """Thread-safe CNPG Postgres (or SQLite fallback) execution & delivery store."""

    def __init__(
        self,
        database_url: str = "",
        *,
        fallback_path: Path | None = None,
        clock: Callable[[], float] = time.time,
        pg_connect: Callable[[str], Any] | None = None,
    ):
        self.dialect, self.target = parse_database_url(database_url, fallback_path)
        self.clock = clock
        self._pg_connect = pg_connect or _default_pg_connect
        self._lock = threading.RLock()
        self._conn: Any = None
        self._closed = False

    def __enter__(self) -> "ExecutionStore":
        return self

    def __exit__(self, *_exc: Any) -> None:
        self.close()

    def close(self) -> None:
        with self._lock:
            self._closed = True
            if self._conn is not None:
                self._conn.close()
                self._conn = None

    def _open(self) -> Any:
        if self._closed:
            raise ExecutionStoreError(503, "store_closed", "the execution store is shutting down")
        if self._conn is None:
            if self.dialect == "sqlite":
                if self.target != ":memory:":
                    Path(self.target).parent.mkdir(parents=True, exist_ok=True)
                conn = sqlite3.connect(self.target, timeout=60, check_same_thread=False)
                conn.row_factory = sqlite3.Row
                if self.target != ":memory:":
                    conn.execute("PRAGMA journal_mode=WAL")
                conn.execute("PRAGMA foreign_keys=ON")
                self._conn = conn
            else:
                self._conn = self._pg_connect(self.target)
            self._migrate()
        return self._conn

    def _exec(self, sql: str, params: tuple[Any, ...] | list[Any] = ()) -> Any:
        conn = self._open()
        bound = _to_pg_placeholders(sql) if self.dialect == "postgres" else sql
        cur = conn.cursor()
        try:
            cur.execute(bound, tuple(params))
        except BaseException:
            cur.close()
            self._rollback()
            raise
        return cur

    def _fetchone(self, sql: str, params: tuple[Any, ...] | list[Any] = ()) -> dict[str, Any] | None:
        cur = self._exec(sql, params)
        try:
            row = cur.fetchone()
            return dict(row) if row is not None else None
        finally:
            cur.close()

    def _fetchall(self, sql: str, params: tuple[Any, ...] | list[Any] = ()) -> list[dict[str, Any]]:
        cur = self._exec(sql, params)
        try:
            return [dict(r) for r in cur.fetchall()]
        finally:
            cur.close()

    def _commit(self) -> None:
        if self._conn is not None:
            self._conn.commit()

    def _rollback(self) -> None:
        if self._conn is not None:
            self._conn.rollback()

    def _migrate(self) -> None:
        assert self._conn is not None
        ts_type = "DOUBLE PRECISION" if self.dialect == "postgres" else "REAL"
        cur = self._conn.cursor()
        try:
            cur.execute(
                f"""
                CREATE TABLE IF NOT EXISTS schema_migrations (
                  version     INTEGER PRIMARY KEY,
                  name        TEXT NOT NULL,
                  applied_at  {ts_type} NOT NULL
                )
                """
            )
            self._conn.commit()
            cur.execute("SELECT version FROM schema_migrations")
            applied = {int(dict(r)["version"]) for r in cur.fetchall()}
        finally:
            cur.close()

        for mig in load_migrations(self.dialect):
            if mig.version in applied:
                continue
            cur = self._conn.cursor()
            try:
                for stmt in split_sql_statements(mig.sql):
                    cur.execute(stmt)
                insert_sql = "INSERT INTO schema_migrations (version, name, applied_at) VALUES (?, ?, ?)"
                if self.dialect == "postgres":
                    insert_sql = _to_pg_placeholders(insert_sql)
                cur.execute(insert_sql, (mig.version, mig.name, self.clock()))
                self._conn.commit()
            except BaseException:
                self._conn.rollback()
                raise
            finally:
                cur.close()

    def ensure_migrated(self) -> list[dict[str, Any]]:
        """Open connection, apply pending migrations, and return applied migration records."""
        with self._lock:
            self._open()
            return self._fetchall("SELECT version, name, applied_at FROM schema_migrations ORDER BY version ASC")

    # ------------------------------------------------------------------
    # Deliveries
    # ------------------------------------------------------------------

    def record_delivery(
        self,
        *,
        plan_key: str,
        repository: str,
        pr_number: int,
        attribution: str,
        source: str,
        forge_kind: str = "github",
        project: str = "",
        pr_url: str = "",
        pr_title: str = "",
        head_branch: str = "",
        merge_commit_sha: str = "",
        delivery_id: str = "",
        merged_at: str = "",
        metadata: dict[str, Any] | None = None,
    ) -> tuple[dict[str, Any], bool]:
        """Idempotently record a merged PR story delivery.

        Uniqueness is keyed by ``(plan_key, repository, pr_number)``.
        Returns ``(record, created)``.
        """
        key = plan_key.strip().lower()
        change_name, sep, story_id = key.partition("/")
        if not sep or not change_name or not story_id:
            raise ExecutionStoreError(400, "invalid_plan_key", f"invalid plan_key {plan_key!r}")
        repo = repository.strip()
        if "/" not in repo:
            raise ExecutionStoreError(400, "invalid_repository", f"invalid repository {repository!r}")
        if int(pr_number) <= 0:
            raise ExecutionStoreError(400, "invalid_pr_number", "pr_number must be positive")
        clean_attr = attribution.strip().lower()
        if clean_attr not in DELIVERY_ATTRIBUTIONS:
            raise ExecutionStoreError(400, "invalid_attribution", f"attribution must be one of {DELIVERY_ATTRIBUTIONS}")
        clean_source = source.strip().lower()
        if clean_source not in DELIVERY_SOURCES:
            raise ExecutionStoreError(400, "invalid_source", f"source must be one of {DELIVERY_SOURCES}")
        clean_forge = forge_kind.strip().lower() or "github"
        if clean_forge not in FORGE_KINDS:
            raise ExecutionStoreError(400, "invalid_forge_kind", f"forge_kind must be one of {FORGE_KINDS}")

        pr_ref = f"{repo}#{int(pr_number)}"
        now = self.clock()
        with self._lock:
            existing = self._fetchone(
                "SELECT * FROM deliveries WHERE plan_key = ? AND repository = ? AND pr_number = ?",
                (key, repo, int(pr_number)),
            )
            if existing is not None:
                return _delivery_row(existing), False
            cur = self._exec(
                """
                INSERT INTO deliveries
                  (project, plan_key, change_name, story_id, forge_kind, repository, pr_number, pr_ref,
                   pr_url, pr_title, head_branch, merge_commit_sha, attribution, source, delivery_id,
                   merged_at, recorded_at, metadata_json)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT (plan_key, repository, pr_number) DO NOTHING
                """,
                (
                    project.strip(),
                    key,
                    change_name,
                    story_id,
                    clean_forge,
                    repo,
                    int(pr_number),
                    pr_ref,
                    pr_url.strip(),
                    pr_title.strip(),
                    head_branch.strip(),
                    merge_commit_sha.strip(),
                    clean_attr,
                    clean_source,
                    delivery_id.strip(),
                    merged_at.strip(),
                    now,
                    json.dumps(metadata or {}),
                ),
            )
            created = bool(cur.rowcount)
            cur.close()
            self._commit()
            row = self._fetchone(
                "SELECT * FROM deliveries WHERE plan_key = ? AND repository = ? AND pr_number = ?",
                (key, repo, int(pr_number)),
            )
        assert row is not None
        return _delivery_row(row), created

    def list_deliveries(
        self,
        *,
        project: str | None = None,
        change: str | None = None,
        plan_key: str | None = None,
        repository: str | None = None,
        source: str | None = None,
        limit: int = 200,
    ) -> list[dict[str, Any]]:
        clauses: list[str] = []
        params: list[Any] = []
        if project:
            clauses.append("project = ?")
            params.append(project.strip())
        if change:
            clauses.append("change_name = ?")
            params.append(change.strip().lower())
        if plan_key:
            clauses.append("plan_key = ?")
            params.append(plan_key.strip().lower())
        if repository:
            clauses.append("repository = ?")
            params.append(repository.strip())
        if source:
            clauses.append("source = ?")
            params.append(source.strip().lower())
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        lim = max(1, min(int(limit), 1000))
        params.append(lim)
        with self._lock:
            rows = self._fetchall(
                f"SELECT * FROM deliveries {where} ORDER BY recorded_at DESC, id DESC LIMIT ?",
                params,
            )
        return [_delivery_row(r) for r in rows]

    def delivered_plan_keys(self, *, project: str | None = None) -> set[str]:
        """Return every story ``plan_key`` recorded as delivered in CNPG ``deliveries``."""
        with self._lock:
            if project:
                rows = self._fetchall(
                    "SELECT DISTINCT plan_key FROM deliveries WHERE project = ? OR project = ''",
                    (project.strip(),),
                )
            else:
                rows = self._fetchall("SELECT DISTINCT plan_key FROM deliveries")
        return {str(r["plan_key"]) for r in rows}

    # ------------------------------------------------------------------
    # Forge sync state & webhook idempotency
    # ------------------------------------------------------------------

    def record_webhook_event(
        self,
        forge_kind: str,
        delivery_id: str,
        *,
        event_type: str = "",
        repository: str = "",
        payload_sha256: str = "",
        status: str = "processed",
    ) -> bool:
        """Record a webhook delivery ID once. Returns ``True`` if new, ``False`` on replay."""
        clean_forge = forge_kind.strip().lower()
        if clean_forge not in FORGE_KINDS:
            raise ExecutionStoreError(400, "invalid_forge_kind", f"forge_kind must be one of {FORGE_KINDS}")
        did = delivery_id.strip()
        if not did:
            raise ExecutionStoreError(400, "invalid_delivery_id", "delivery_id is required")
        now = self.clock()
        with self._lock:
            cur = self._exec(
                """
                INSERT INTO forge_webhook_events
                  (forge_kind, delivery_id, event_type, repository, payload_sha256, status, received_at)
                VALUES (?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT (forge_kind, delivery_id) DO NOTHING
                """,
                (clean_forge, did, event_type.strip(), repository.strip(), payload_sha256.strip(), status.strip(), now),
            )
            is_new = bool(cur.rowcount)
            cur.close()
            self._commit()
        return is_new

    def get_sync_state(self, forge_kind: str, repository: str) -> dict[str, Any] | None:
        with self._lock:
            row = self._fetchone(
                "SELECT * FROM forge_sync_state WHERE forge_kind = ? AND repository = ?",
                (forge_kind.strip().lower(), repository.strip()),
            )
        return _sync_state_row(row) if row is not None else None

    def list_sync_states(
        self,
        *,
        forge_kind: str | None = None,
        repository: str | None = None,
    ) -> list[dict[str, Any]]:
        clauses: list[str] = []
        params: list[Any] = []
        if forge_kind:
            clauses.append("forge_kind = ?")
            params.append(forge_kind.strip().lower())
        if repository:
            clauses.append("repository = ?")
            params.append(repository.strip())
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        with self._lock:
            rows = self._fetchall(
                f"SELECT * FROM forge_sync_state {where} ORDER BY forge_kind ASC, repository ASC",
                params,
            )
        return [_sync_state_row(r) for r in rows]

    def update_sync_state(
        self,
        forge_kind: str,
        repository: str,
        *,
        cursor_updated_at: str | None = None,
        last_pr_number: int | None = None,
        last_delivery_id: str | None = None,
        last_webhook_at: float | None = None,
        last_poll_at: float | None = None,
        last_error: str | None = None,
        synced_delta: int = 0,
    ) -> dict[str, Any]:
        """Monotonically advance ``forge_sync_state`` for ``(forge_kind, repository)``."""
        clean_forge = forge_kind.strip().lower()
        if clean_forge not in FORGE_KINDS:
            raise ExecutionStoreError(400, "invalid_forge_kind", f"forge_kind must be one of {FORGE_KINDS}")
        repo = repository.strip()
        if "/" not in repo:
            raise ExecutionStoreError(400, "invalid_repository", f"invalid repository {repository!r}")
        now = self.clock()
        with self._lock:
            existing = self._fetchone(
                "SELECT * FROM forge_sync_state WHERE forge_kind = ? AND repository = ?",
                (clean_forge, repo),
            )
            if existing is None:
                new_cursor = (cursor_updated_at or "").strip()
                new_pr = int(last_pr_number or 0)
                new_deliv = (last_delivery_id or "").strip()
                new_wh = last_webhook_at
                new_poll = last_poll_at
                new_err = (last_error or "").strip()
                new_count = max(0, int(synced_delta))
                cur = self._exec(
                    """
                    INSERT INTO forge_sync_state
                      (forge_kind, repository, cursor_updated_at, last_pr_number, last_delivery_id,
                       last_webhook_at, last_poll_at, last_error, synced_count, updated_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (clean_forge, repo, new_cursor, new_pr, new_deliv, new_wh, new_poll, new_err, new_count, now),
                )
                cur.close()
            else:
                cur_cursor = str(existing["cursor_updated_at"] or "")
                cand_cursor = (cursor_updated_at or "").strip()
                cur_pr = int(existing["last_pr_number"] or 0)
                if cand_cursor and cand_cursor > cur_cursor:
                    new_cursor = cand_cursor
                    new_pr = int(last_pr_number) if last_pr_number is not None else 0
                elif cand_cursor and cand_cursor == cur_cursor:
                    new_cursor = cur_cursor
                    new_pr = max(cur_pr, int(last_pr_number)) if last_pr_number is not None else cur_pr
                else:
                    new_cursor = cur_cursor
                    new_pr = (
                        max(cur_pr, int(last_pr_number))
                        if (not cur_cursor and last_pr_number is not None)
                        else cur_pr
                    )
                new_deliv = (last_delivery_id or "").strip() or str(existing["last_delivery_id"] or "")
                new_wh = last_webhook_at if last_webhook_at is not None else existing["last_webhook_at"]
                new_poll = last_poll_at if last_poll_at is not None else existing["last_poll_at"]
                new_err = last_error.strip() if last_error is not None else str(existing["last_error"] or "")
                new_count = int(existing["synced_count"] or 0) + max(0, int(synced_delta))
                cur = self._exec(
                    """
                    UPDATE forge_sync_state
                    SET cursor_updated_at = ?, last_pr_number = ?, last_delivery_id = ?,
                        last_webhook_at = ?, last_poll_at = ?, last_error = ?,
                        synced_count = ?, updated_at = ?
                    WHERE forge_kind = ? AND repository = ?
                    """,
                    (new_cursor, new_pr, new_deliv, new_wh, new_poll, new_err, new_count, now, clean_forge, repo),
                )
                cur.close()
            self._commit()
            row = self._fetchone(
                "SELECT * FROM forge_sync_state WHERE forge_kind = ? AND repository = ?",
                (clean_forge, repo),
            )
        assert row is not None
        return _sync_state_row(row)

    # ------------------------------------------------------------------
    # Attention items (unified runtime + projected planlib backlog)
    # ------------------------------------------------------------------

    def create_attention_item(
        self,
        *,
        kind: str,
        title: str,
        category: str = "",
        summary: str = "",
        source: str = "",
        severity: str = "medium",
        decision_mode: str = "runtime_hitl",
        decision_command: str = "",
        workstream_id: str = "",
        gate_id: str = "",
        project: str = "",
        environment: str = "",
        url: str = "",
        dedup_key: str = "",
        metadata: dict[str, Any] | None = None,
        item_id: str | None = None,
    ) -> tuple[dict[str, Any], bool]:
        clean_kind = kind.strip().lower()
        if clean_kind not in ATTENTION_KINDS:
            raise ExecutionStoreError(400, "invalid_kind", f"kind must be one of {', '.join(ATTENTION_KINDS)}")
        clean_category = category.strip().lower() or ("backlog" if clean_kind in BACKLOG_ATTENTION_KINDS else "runtime")
        if clean_category not in ("runtime", "backlog"):
            raise ExecutionStoreError(400, "invalid_category", "category must be 'runtime' or 'backlog'")
        clean_title = " ".join(title.split()).strip()
        if not clean_title:
            raise ExecutionStoreError(400, "invalid_inbox_item", "inbox item title is required")
        clean_mode = decision_mode.strip().lower() or "runtime_hitl"
        if clean_mode not in DECISION_MODES:
            raise ExecutionStoreError(
                400, "invalid_decision_mode", f"decision_mode must be one of {', '.join(DECISION_MODES)}"
            )
        if clean_kind == "draft_approval_batch" and clean_mode != "signed_git":
            raise ExecutionStoreError(
                400,
                "invalid_decision_mode",
                "draft_approval_batch items must use decision_mode='signed_git' per plan-decisions-in-git",
            )
        iid = (item_id or f"{clean_kind.replace('_', '-')}-{uuid.uuid4().hex[:8]}").strip()
        gid = (gate_id or iid).strip()
        sev = normalize_severity(severity)
        now = self.clock()
        with self._lock:
            existing = self._fetchone("SELECT * FROM attention_items WHERE id = ?", (iid,))
            if existing is not None:
                return _attention_row(existing), False
            cur = self._exec(
                """
                INSERT INTO attention_items
                  (id, kind, category, source, severity, title, summary, status, decision_mode, decision_command,
                   workstream_id, gate_id, project, environment, url, dedup_key, metadata_json, created_at, updated_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, 'pending', ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    iid,
                    clean_kind,
                    clean_category,
                    source.strip(),
                    sev,
                    clean_title,
                    summary.strip(),
                    clean_mode,
                    decision_command.strip(),
                    workstream_id.strip(),
                    gid,
                    project.strip(),
                    environment.strip(),
                    url.strip(),
                    dedup_key.strip(),
                    json.dumps(metadata or {}),
                    now,
                    now,
                ),
            )
            cur.close()
            self._commit()
            row = self._fetchone("SELECT * FROM attention_items WHERE id = ?", (iid,))
        assert row is not None
        return _attention_row(row), True

    def reconcile_backlog_items(self, project: str, items: list[dict[str, Any]]) -> dict[str, int]:
        """Synchronize projected ``planlib next`` items for ``project`` into ``attention_items``.

        - Upserts active backlog items (preserving ``created_at`` on existing pending rows).
        - Marks previously pending backlog items for ``project`` that are no longer active
          as ``status='resolved'``, ``resolution='reconciled'`` — NEVER forging
          ``'approved'`` or ``'rejected'`` for ``decision_mode='signed_git'`` items.
        - Leaves ``category='runtime'`` items untouched.
        """
        proj = project.strip()
        now = self.clock()
        active_ids: set[str] = set()
        upserted = 0
        resolved = 0

        with self._lock:
            existing_rows = self._fetchall(
                "SELECT id, status, created_at FROM attention_items WHERE category = 'backlog' AND project = ?",
                (proj,),
            )
            existing_by_id = {r["id"]: r for r in existing_rows}

            for item in items:
                iid = str(item["id"]).strip()
                active_ids.add(iid)
                kind = str(item["kind"]).strip().lower()
                if kind not in BACKLOG_ATTENTION_KINDS:
                    raise ExecutionStoreError(400, "invalid_kind", f"unsupported backlog item kind {kind!r}")
                mode = str(item.get("decision_mode") or "informational").strip().lower()
                if mode not in DECISION_MODES:
                    raise ExecutionStoreError(400, "invalid_decision_mode", f"invalid decision_mode {mode!r}")
                if kind == "draft_approval_batch" and mode != "signed_git":
                    raise ExecutionStoreError(
                        400,
                        "invalid_decision_mode",
                        "draft_approval_batch items must use decision_mode='signed_git' per plan-decisions-in-git",
                    )
                sev = normalize_severity(item.get("severity"))
                title = " ".join(str(item.get("title") or "").split()).strip()
                summary = str(item.get("summary") or "").strip()
                cmd = str(item.get("decision_command") or "").strip()
                gid = str(item.get("gate_id") or iid).strip()
                dedup = str(item.get("dedup_key") or iid).strip()
                meta_json = json.dumps(item.get("metadata") or {})
                source = str(item.get("source") or "planlib").strip()
                url = str(item.get("url") or "").strip()

                prev = existing_by_id.get(iid)
                if prev is None:
                    cur = self._exec(
                        """
                        INSERT INTO attention_items
                          (id, kind, category, source, severity, title, summary, status, decision_mode,
                           decision_command, workstream_id, gate_id, project, environment, url, dedup_key,
                           metadata_json, created_at, updated_at)
                        VALUES (?, ?, 'backlog', ?, ?, ?, ?, 'pending', ?, ?, '', ?, ?, '', ?, ?, ?, ?, ?)
                        """,
                        (iid, kind, source, sev, title, summary, mode, cmd, gid, proj, url, dedup, meta_json, now, now),
                    )
                    cur.close()
                else:
                    created_at = float(prev["created_at"]) if prev["status"] == "pending" else now
                    cur = self._exec(
                        """
                        UPDATE attention_items
                        SET kind = ?, source = ?, severity = ?, title = ?, summary = ?,
                            status = 'pending', decision_mode = ?, decision_command = ?, gate_id = ?,
                            url = ?, dedup_key = ?, metadata_json = ?, created_at = ?, updated_at = ?,
                            resolved_at = NULL, resolved_by = '', resolution = '', resolution_reason = ''
                        WHERE id = ?
                        """,
                        (kind, source, sev, title, summary, mode, cmd, gid, url, dedup, meta_json, created_at, now, iid),
                    )
                    cur.close()
                upserted += 1

            for prev_id, prev in existing_by_id.items():
                if prev_id not in active_ids and prev["status"] == "pending":
                    cur = self._exec(
                        """
                        UPDATE attention_items
                        SET status = 'resolved', updated_at = ?, resolved_at = ?,
                            resolved_by = 'planlib', resolution = 'reconciled',
                            resolution_reason = 'no longer pending in live backlog projection'
                        WHERE id = ?
                        """,
                        (now, now, prev_id),
                    )
                    cur.close()
                    resolved += 1

            self._commit()
        return {"upserted": upserted, "resolved": resolved}

    def list_attention_items(
        self,
        *,
        kind: str | None = None,
        category: str | None = None,
        severity: str | None = None,
        project: str | None = None,
        include_resolved: bool = False,
    ) -> list[dict[str, Any]]:
        clauses: list[str] = []
        params: list[Any] = []
        if not include_resolved:
            clauses.append("status = 'pending'")
        if kind:
            clauses.append("kind = ?")
            params.append(kind.strip().lower())
        if category:
            clauses.append("category = ?")
            params.append(category.strip().lower())
        if severity:
            clauses.append("severity = ?")
            params.append(normalize_severity(severity))
        if project:
            clauses.append("project = ?")
            params.append(project.strip())
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        with self._lock:
            rows = self._fetchall(f"SELECT * FROM attention_items {where}", params)
        return rank_attention_items([_attention_row(r) for r in rows])

    def get_attention_item(self, item_or_gate_id: str) -> dict[str, Any] | None:
        with self._lock:
            row = self._fetchone(
                "SELECT * FROM attention_items WHERE gate_id = ? OR id = ? LIMIT 1",
                (item_or_gate_id, item_or_gate_id),
            )
        return _attention_row(row) if row is not None else None

    def resolve_gate(
        self,
        gate_id: str,
        decision: str,
        *,
        actor_key: str,
        actor_name: str,
        reason: str = "",
        comment: str = "",
    ) -> dict[str, Any]:
        action = decision.strip().lower()
        if action not in ("approve", "reject"):
            raise ExecutionStoreError(400, "invalid_decision", "decision must be 'approve' or 'reject'")
        now = self.clock()
        with self._lock:
            row = self._fetchone(
                "SELECT * FROM attention_items WHERE gate_id = ? OR id = ? LIMIT 1",
                (gate_id, gate_id),
            )
            if row is None:
                raise ExecutionStoreError(404, "gate_not_found", f"no pending gate {gate_id!r} was found")
            item = _attention_row(row)
            if item["decision_mode"] == "signed_git":
                stored_cmd = item["decision_command"]
                meta = item.get("metadata") or {}
                stories = meta.get("stories") if isinstance(meta.get("stories"), list) else []
                story_key = meta.get("story_key") or ""
                if not story_key and stories:
                    story_key = " ".join(str(s) for s in stories)
                if not story_key and stored_cmd.startswith("planlib decide approve "):
                    parts = stored_cmd.split()
                    if len(parts) >= 4:
                        story_key = parts[3]
                story_key = story_key or item["id"]
                if action == "reject":
                    if stored_cmd and not stored_cmd.startswith("planlib decide approve "):
                        cmd = stored_cmd
                    else:
                        cmd = decide_command("withdraw", story_key, reason=True)
                else:
                    cmd = stored_cmd or decide_command("approve", story_key, reason=False)
                raise ExecutionStoreError(
                    409,
                    "signed_decisions",
                    "decisions for this item require a local signed commit in the spec store; run the command on your workstation",
                    extra={
                        "command": cmd,
                        "gate_id": item["gate_id"],
                        "decision": action,
                        "handoff": "approve-stories",
                    },
                )
            if item["decision_mode"] == "informational":
                raise ExecutionStoreError(
                    409,
                    "not_a_decision_gate",
                    f"item {gate_id!r} is informational ({item['kind']}) and cannot be resolved as a HITL gate",
                )
            if item["status"] != "pending":
                raise ExecutionStoreError(
                    409,
                    "gate_already_resolved",
                    f"gate {gate_id!r} is already {item['status']}",
                )
            new_status = "approved" if action == "approve" else "rejected"
            cur = self._exec(
                """
                INSERT INTO ao_gate_audit (gate_id, decision, actor_key, actor_name, reason, comment, created_at)
                VALUES (?, ?, ?, ?, ?, ?, ?)
                RETURNING id
                """,
                (item["gate_id"], action, actor_key, actor_name, reason.strip(), comment.strip(), now),
            )
            audit_row = cur.fetchone()
            audit_id = int(dict(audit_row)["id"]) if audit_row is not None else 0
            cur.close()
            cur2 = self._exec(
                """
                UPDATE attention_items
                SET status = ?, updated_at = ?, resolved_at = ?, resolved_by = ?, resolution = ?, resolution_reason = ?
                WHERE id = ?
                """,
                (new_status, now, now, actor_name or actor_key, action, reason.strip(), item["id"]),
            )
            cur2.close()
            self._commit()
            updated = self._fetchone("SELECT * FROM attention_items WHERE id = ?", (item["id"],))
        assert updated is not None
        return {
            "status": "resolved",
            "audit_id": audit_id,
            "gate_id": item["gate_id"],
            "item_id": item["id"],
            "decision": action,
            "actor": {"key": actor_key, "name": actor_name},
            "reason": reason.strip(),
            "comment": comment.strip(),
            "resolved_at": now,
            "item": _attention_row(updated),
        }

    def gate_audits(self, gate_id: str) -> list[dict[str, Any]]:
        with self._lock:
            return self._fetchall(
                "SELECT * FROM ao_gate_audit WHERE gate_id = ? ORDER BY id ASC",
                (gate_id,),
            )

    # ------------------------------------------------------------------
    # Workstreams
    # ------------------------------------------------------------------

    def upsert_workstream(
        self,
        *,
        workstream_id: str,
        project: str = "",
        plan_key: str = "",
        kind: str = "engineering",
        status: str = "running",
        repository: str = "",
        branch: str = "",
        pr_ref: str = "",
        worker_host: str = "",
        session_id: str = "",
        metadata: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        wid = workstream_id.strip()
        if not wid:
            raise ExecutionStoreError(400, "invalid_workstream", "workstream id is required")
        clean_status = status.strip().lower()
        if clean_status not in WORKSTREAM_STATUSES:
            raise ExecutionStoreError(400, "invalid_status", f"status must be one of {WORKSTREAM_STATUSES}")
        now = self.clock()
        completed_at = now if clean_status in ("completed", "failed", "cancelled") else None
        with self._lock:
            existing = self._fetchone("SELECT * FROM workstreams WHERE id = ?", (wid,))
            if existing is None:
                cur = self._exec(
                    """
                    INSERT INTO workstreams
                      (id, project, plan_key, kind, status, repository, branch, pr_ref,
                       worker_host, session_id, metadata_json, created_at, updated_at, completed_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        wid,
                        project.strip(),
                        plan_key.strip().lower(),
                        kind.strip() or "engineering",
                        clean_status,
                        repository.strip(),
                        branch.strip(),
                        pr_ref.strip(),
                        worker_host.strip(),
                        session_id.strip(),
                        json.dumps(metadata or {}),
                        now,
                        now,
                        completed_at,
                    ),
                )
                cur.close()
            else:
                cur = self._exec(
                    """
                    UPDATE workstreams
                    SET project = ?, plan_key = ?, kind = ?, status = ?, repository = ?, branch = ?,
                        pr_ref = ?, worker_host = ?, session_id = ?, metadata_json = ?,
                        updated_at = ?, completed_at = COALESCE(?, completed_at)
                    WHERE id = ?
                    """,
                    (
                        project.strip() or existing["project"],
                        plan_key.strip().lower() or existing["plan_key"],
                        kind.strip() or existing["kind"],
                        clean_status,
                        repository.strip() or existing["repository"],
                        branch.strip() or existing["branch"],
                        pr_ref.strip() or existing["pr_ref"],
                        worker_host.strip() or existing["worker_host"],
                        session_id.strip() or existing["session_id"],
                        json.dumps(metadata if metadata is not None else _parse_json_obj(existing["metadata_json"])),
                        now,
                        completed_at,
                        wid,
                    ),
                )
                cur.close()
            self._commit()
            row = self._fetchone("SELECT * FROM workstreams WHERE id = ?", (wid,))
        assert row is not None
        return _workstream_row(row)

    def get_workstream(self, workstream_id: str) -> dict[str, Any] | None:
        with self._lock:
            row = self._fetchone("SELECT * FROM workstreams WHERE id = ?", (workstream_id.strip(),))
        return _workstream_row(row) if row is not None else None

    def list_workstreams(
        self,
        *,
        project: str | None = None,
        plan_key: str | None = None,
        status: str | None = None,
        kind: str | None = None,
    ) -> list[dict[str, Any]]:
        clauses: list[str] = []
        params: list[Any] = []
        if project:
            clauses.append("project = ?")
            params.append(project.strip())
        if plan_key:
            clauses.append("plan_key = ?")
            params.append(plan_key.strip().lower())
        if status:
            clauses.append("status = ?")
            params.append(status.strip().lower())
        if kind:
            clauses.append("kind = ?")
            params.append(kind.strip().lower())
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        with self._lock:
            rows = self._fetchall(
                f"SELECT * FROM workstreams {where} ORDER BY updated_at DESC, id ASC",
                params,
            )
        return [_workstream_row(r) for r in rows]

    # ------------------------------------------------------------------
    # Operator goals
    # ------------------------------------------------------------------

    def list_goals(self, *, status: str | None = None, project: str | None = None) -> list[dict[str, Any]]:
        clauses: list[str] = []
        params: list[Any] = []
        if status:
            clauses.append("status = ?")
            params.append(status.strip().lower())
        if project:
            clauses.append("project = ?")
            params.append(project.strip())
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        with self._lock:
            rows = self._fetchall(
                f"SELECT * FROM ao_goals {where} ORDER BY priority ASC, created_at ASC, id ASC",
                params,
            )
        return [_goal_row(r) for r in rows]

    def add_goal(
        self,
        *,
        title: str,
        description: str = "",
        priority: int = 50,
        project: str = "",
        tags: list[str] | None = None,
        created_by: str = "",
        goal_id: str | None = None,
    ) -> dict[str, Any]:
        clean_title = " ".join(title.split()).strip()
        if not clean_title:
            raise ExecutionStoreError(400, "invalid_goal", "goal title is required")
        if priority < 0 or priority > 1000:
            raise ExecutionStoreError(400, "invalid_priority", "priority must be between 0 and 1000")
        gid = (goal_id or f"goal-{uuid.uuid4().hex[:8]}").strip()
        now = self.clock()
        clean_tags = [t.strip() for t in (tags or []) if t and t.strip()]
        with self._lock:
            existing = self._fetchone("SELECT id FROM ao_goals WHERE id = ?", (gid,))
            if existing is not None:
                raise ExecutionStoreError(409, "goal_exists", f"goal {gid!r} already exists")
            cur = self._exec(
                """
                INSERT INTO ao_goals
                  (id, title, description, status, priority, project, tags_json, created_by, created_at, updated_at, status_reason)
                VALUES (?, ?, ?, 'active', ?, ?, ?, ?, ?, ?, '')
                """,
                (gid, clean_title, description.strip(), int(priority), project.strip(), json.dumps(clean_tags), created_by, now, now),
            )
            cur.close()
            self._commit()
            row = self._fetchone("SELECT * FROM ao_goals WHERE id = ?", (gid,))
        assert row is not None
        return _goal_row(row)

    def _require_goal(self, goal_id: str) -> dict[str, Any]:
        row = self._fetchone("SELECT * FROM ao_goals WHERE id = ?", (goal_id,))
        if row is None:
            raise ExecutionStoreError(404, "goal_not_found", f"goal {goal_id!r} was not found")
        return row

    def set_goal_status(self, goal_id: str, status: str, *, reason: str = "") -> dict[str, Any]:
        if status not in GOAL_STATUSES:
            raise ExecutionStoreError(400, "invalid_status", f"status must be one of {', '.join(GOAL_STATUSES)}")
        now = self.clock()
        with self._lock:
            self._require_goal(goal_id)
            cur = self._exec(
                "UPDATE ao_goals SET status = ?, status_reason = ?, updated_at = ? WHERE id = ?",
                (status, reason.strip(), now, goal_id),
            )
            cur.close()
            self._commit()
            row = self._fetchone("SELECT * FROM ao_goals WHERE id = ?", (goal_id,))
        assert row is not None
        return _goal_row(row)

    def reprioritize_goal(self, goal_id: str, priority: int, *, reason: str = "") -> dict[str, Any]:
        if priority < 0 or priority > 1000:
            raise ExecutionStoreError(400, "invalid_priority", "priority must be between 0 and 1000")
        now = self.clock()
        with self._lock:
            self._require_goal(goal_id)
            cur = self._exec(
                "UPDATE ao_goals SET priority = ?, status_reason = COALESCE(NULLIF(?, ''), status_reason), updated_at = ? WHERE id = ?",
                (int(priority), reason.strip(), now, goal_id),
            )
            cur.close()
            self._commit()
            row = self._fetchone("SELECT * FROM ao_goals WHERE id = ?", (goal_id,))
        assert row is not None
        return _goal_row(row)

    # ------------------------------------------------------------------
    # Interactive sandbox sessions
    # ------------------------------------------------------------------

    def create_interactive_session(
        self,
        *,
        session_id: str | None = None,
        owner_principal: str,
        owner_key: str,
        owner_groups: list[str] | tuple[str, ...] = (),
        profile: str,
        workclass: str = "",
        status: str = "creating",
        workspace_uri: str,
        workspace_bindings: list[dict[str, Any]] | None = None,
        model: str = "",
        provider: str = "",
        nested: bool = False,
        backend: str = "gvisor",
        worker_id: str = "",
        hatchet_run_id: str = "",
        sandbox_id: str = "",
        broker_url: str = "",
        acp_session_id: str = "",
        checkpoint_ref: str = "",
        capability_grant: dict[str, Any] | None = None,
        idle_timeout_seconds: int = 900,
        metadata: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        clean_status = status.strip().lower()
        if clean_status not in INTERACTIVE_SESSION_STATUSES:
            raise ExecutionStoreError(
                400,
                "invalid_status",
                f"status must be one of {', '.join(INTERACTIVE_SESSION_STATUSES)}",
            )
        if int(idle_timeout_seconds) <= 0:
            raise ExecutionStoreError(400, "invalid_idle_timeout", "idle_timeout_seconds must be positive")
        sid = (session_id or f"isess-{uuid.uuid4().hex[:12]}").strip()
        if not sid:
            raise ExecutionStoreError(400, "invalid_session_id", "session_id is required")
        now = self.clock()
        groups_list = [str(g).strip() for g in owner_groups if str(g).strip()]
        with self._lock:
            existing = self._fetchone("SELECT id FROM interactive_sessions WHERE id = ?", (sid,))
            if existing is not None:
                raise ExecutionStoreError(409, "session_exists", f"interactive session {sid!r} already exists")
            cur = self._exec(
                """
                INSERT INTO interactive_sessions (
                  id, owner_principal, owner_key, owner_groups_json, profile, workclass,
                  status, workspace_uri, workspace_bindings_json, model, provider,
                  nested, backend, worker_id, hatchet_run_id, sandbox_id, broker_url,
                  acp_session_id, checkpoint_ref, capability_grant_json, idle_timeout_seconds,
                  last_activity_at, hibernated_at, created_at, updated_at, stopped_at, metadata_json
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    sid,
                    owner_principal.strip(),
                    owner_key.strip(),
                    json.dumps(groups_list),
                    profile.strip(),
                    workclass.strip(),
                    clean_status,
                    workspace_uri.strip(),
                    json.dumps(list(workspace_bindings or [])),
                    model.strip(),
                    provider.strip(),
                    1 if nested else 0,
                    backend.strip() or ("smolvm" if nested else "gvisor"),
                    worker_id.strip(),
                    hatchet_run_id.strip(),
                    sandbox_id.strip(),
                    broker_url.strip(),
                    acp_session_id.strip() or sid,
                    checkpoint_ref.strip(),
                    json.dumps(dict(capability_grant or {})),
                    int(idle_timeout_seconds),
                    now,
                    now if clean_status == "hibernated" else None,
                    now,
                    now,
                    now if clean_status == "stopped" else None,
                    json.dumps(dict(metadata or {})),
                ),
            )
            cur.close()
            self._commit()
            row = self._fetchone("SELECT * FROM interactive_sessions WHERE id = ?", (sid,))
        assert row is not None
        return _interactive_session_row(row)

    def get_interactive_session(self, session_id: str) -> dict[str, Any] | None:
        with self._lock:
            row = self._fetchone("SELECT * FROM interactive_sessions WHERE id = ?", (session_id.strip(),))
        return _interactive_session_row(row) if row is not None else None

    def list_interactive_sessions(
        self,
        *,
        owner_principal: str | None = None,
        status: str | None = None,
        profile: str | None = None,
        limit: int = 200,
    ) -> list[dict[str, Any]]:
        clauses: list[str] = []
        params: list[Any] = []
        if owner_principal:
            clauses.append("owner_principal = ?")
            params.append(owner_principal.strip())
        if status:
            clauses.append("status = ?")
            params.append(status.strip().lower())
        if profile:
            clauses.append("profile = ?")
            params.append(profile.strip())
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        params.append(max(1, min(int(limit), 1000)))
        with self._lock:
            rows = self._fetchall(
                f"SELECT * FROM interactive_sessions {where} ORDER BY updated_at DESC, id ASC LIMIT ?",
                params,
            )
        return [_interactive_session_row(r) for r in rows]

    def update_interactive_session(
        self,
        session_id: str,
        *,
        status: str | None = None,
        model: str | None = None,
        provider: str | None = None,
        backend: str | None = None,
        worker_id: str | None = None,
        hatchet_run_id: str | None = None,
        sandbox_id: str | None = None,
        broker_url: str | None = None,
        acp_session_id: str | None = None,
        checkpoint_ref: str | None = None,
        capability_grant: dict[str, Any] | None = None,
        idle_timeout_seconds: int | None = None,
        touch_activity: bool = False,
        metadata: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        sid = session_id.strip()
        now = self.clock()
        with self._lock:
            existing = self._fetchone("SELECT * FROM interactive_sessions WHERE id = ?", (sid,))
            if existing is None:
                raise ExecutionStoreError(404, "session_not_found", f"interactive session {sid!r} was not found")

            next_status = existing["status"]
            if status is not None:
                clean_status = status.strip().lower()
                if clean_status not in INTERACTIVE_SESSION_STATUSES:
                    raise ExecutionStoreError(
                        400,
                        "invalid_status",
                        f"status must be one of {', '.join(INTERACTIVE_SESSION_STATUSES)}",
                    )
                next_status = clean_status

            hibernated_at = existing["hibernated_at"]
            stopped_at = existing["stopped_at"]
            if next_status == "hibernated":
                hibernated_at = now
            elif next_status == "running":
                hibernated_at = None
                stopped_at = None
            elif next_status == "stopped":
                stopped_at = now

            next_idle = int(existing["idle_timeout_seconds"])
            if idle_timeout_seconds is not None:
                if int(idle_timeout_seconds) <= 0:
                    raise ExecutionStoreError(400, "invalid_idle_timeout", "idle_timeout_seconds must be positive")
                next_idle = int(idle_timeout_seconds)

            merged_meta = _parse_json_obj(existing["metadata_json"])
            if metadata is not None:
                merged_meta.update(metadata)

            next_grant_json = (
                json.dumps(capability_grant)
                if capability_grant is not None
                else (
                    existing["capability_grant_json"]
                    if isinstance(existing["capability_grant_json"], str)
                    else json.dumps(existing["capability_grant_json"])
                )
            )
            last_activity = now if touch_activity else float(existing["last_activity_at"])

            cur = self._exec(
                """
                UPDATE interactive_sessions
                SET status = ?,
                    model = ?,
                    provider = ?,
                    backend = ?,
                    worker_id = ?,
                    hatchet_run_id = ?,
                    sandbox_id = ?,
                    broker_url = ?,
                    acp_session_id = ?,
                    checkpoint_ref = ?,
                    capability_grant_json = ?,
                    idle_timeout_seconds = ?,
                    last_activity_at = ?,
                    hibernated_at = ?,
                    updated_at = ?,
                    stopped_at = ?,
                    metadata_json = ?
                WHERE id = ?
                """,
                (
                    next_status,
                    existing["model"] if model is None else model.strip(),
                    existing["provider"] if provider is None else provider.strip(),
                    existing["backend"] if backend is None else backend.strip(),
                    existing["worker_id"] if worker_id is None else worker_id.strip(),
                    existing["hatchet_run_id"] if hatchet_run_id is None else hatchet_run_id.strip(),
                    existing["sandbox_id"] if sandbox_id is None else sandbox_id.strip(),
                    existing["broker_url"] if broker_url is None else broker_url.strip(),
                    existing["acp_session_id"] if acp_session_id is None else acp_session_id.strip(),
                    existing["checkpoint_ref"] if checkpoint_ref is None else checkpoint_ref.strip(),
                    next_grant_json,
                    next_idle,
                    last_activity,
                    hibernated_at,
                    now,
                    stopped_at,
                    json.dumps(merged_meta),
                    sid,
                ),
            )
            cur.close()
            self._commit()
            row = self._fetchone("SELECT * FROM interactive_sessions WHERE id = ?", (sid,))
        assert row is not None
        return _interactive_session_row(row)

    def delete_interactive_session(self, session_id: str) -> bool:
        sid = session_id.strip()
        with self._lock:
            existing = self._fetchone("SELECT id FROM interactive_sessions WHERE id = ?", (sid,))
            if existing is None:
                return False
            for tbl in ("interactive_session_grants", "interactive_session_events"):
                cur_child = self._exec(f"DELETE FROM {tbl} WHERE session_id = ?", (sid,))
                cur_child.close()
            cur = self._exec("DELETE FROM interactive_sessions WHERE id = ?", (sid,))
            cur.close()
            self._commit()
        return True

    def list_idle_interactive_sessions(self, *, now: float | None = None) -> list[dict[str, Any]]:
        check_time = self.clock() if now is None else float(now)
        with self._lock:
            rows = self._fetchall(
                """
                SELECT * FROM interactive_sessions
                WHERE status = 'running' AND (? - last_activity_at) >= idle_timeout_seconds
                ORDER BY last_activity_at ASC, id ASC
                """,
                (check_time,),
            )
        return [_interactive_session_row(r) for r in rows]

    def record_interactive_grant(
        self,
        *,
        session_id: str,
        grant_kind: str,
        target: str,
        granted_by: str,
        reason: str = "",
        ttl_seconds: int = 900,
        grant_id: str | None = None,
    ) -> dict[str, Any]:
        clean_kind = grant_kind.strip().lower()
        if clean_kind not in INTERACTIVE_GRANT_KINDS:
            raise ExecutionStoreError(
                400,
                "invalid_grant_kind",
                f"grant_kind must be one of {', '.join(INTERACTIVE_GRANT_KINDS)}",
            )
        clean_target = target.strip()
        if not clean_target:
            raise ExecutionStoreError(400, "invalid_grant_target", "grant target is required")
        if int(ttl_seconds) <= 0:
            raise ExecutionStoreError(400, "invalid_ttl", "ttl_seconds must be positive")
        gid = (grant_id or f"grant-{uuid.uuid4().hex[:12]}").strip()
        now = self.clock()
        expires_at = now + int(ttl_seconds)
        with self._lock:
            sess = self._fetchone("SELECT id FROM interactive_sessions WHERE id = ?", (session_id.strip(),))
            if sess is None:
                raise ExecutionStoreError(404, "session_not_found", f"interactive session {session_id!r} was not found")
            cur = self._exec(
                """
                INSERT INTO interactive_session_grants
                  (id, session_id, grant_kind, target, granted_by, reason, expires_at, created_at, revoked_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, NULL)
                """,
                (gid, session_id.strip(), clean_kind, clean_target, granted_by.strip(), reason.strip(), expires_at, now),
            )
            cur.close()
            self._commit()
            row = self._fetchone("SELECT * FROM interactive_session_grants WHERE id = ?", (gid,))
        assert row is not None
        return _interactive_grant_row(row)

    def list_interactive_grants(
        self,
        session_id: str,
        *,
        active_only: bool = False,
        now: float | None = None,
    ) -> list[dict[str, Any]]:
        check_time = self.clock() if now is None else float(now)
        with self._lock:
            if active_only:
                rows = self._fetchall(
                    """
                    SELECT * FROM interactive_session_grants
                    WHERE session_id = ? AND revoked_at IS NULL AND expires_at > ?
                    ORDER BY created_at ASC, id ASC
                    """,
                    (session_id.strip(), check_time),
                )
            else:
                rows = self._fetchall(
                    "SELECT * FROM interactive_session_grants WHERE session_id = ? ORDER BY created_at ASC, id ASC",
                    (session_id.strip(),),
                )
        return [_interactive_grant_row(r) for r in rows]

    def append_interactive_event(
        self,
        session_id: str,
        event_type: str,
        payload: dict[str, Any],
    ) -> dict[str, Any]:
        now = self.clock()
        with self._lock:
            cur = self._exec(
                """
                INSERT INTO interactive_session_events (session_id, event_type, payload_json, created_at)
                VALUES (?, ?, ?, ?)
                """,
                (session_id.strip(), event_type.strip(), json.dumps(payload), now),
            )
            cur.close()
            self._commit()
            row = self._fetchone(
                "SELECT * FROM interactive_session_events WHERE session_id = ? ORDER BY seq DESC LIMIT 1",
                (session_id.strip(),),
            )
        assert row is not None
        return _interactive_event_row(row)

    def list_interactive_events(
        self,
        session_id: str,
        *,
        after_seq: int = 0,
        limit: int = 500,
    ) -> list[dict[str, Any]]:
        with self._lock:
            rows = self._fetchall(
                """
                SELECT * FROM interactive_session_events
                WHERE session_id = ? AND seq > ?
                ORDER BY seq ASC
                LIMIT ?
                """,
                (session_id.strip(), int(after_seq), max(1, min(int(limit), 2000))),
            )
        return [_interactive_event_row(r) for r in rows]

    # ------------------------------------------------------------------
    # Per-user provider credential connections (ao auth connect/revoke)
    # ------------------------------------------------------------------

    def upsert_provider_connection(
        self,
        *,
        principal: str,
        provider: str,
        account: str = "",
        opt_in_autonomous: bool = False,
        scopes: list[str] | tuple[str, ...] = (),
        metadata: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        p = principal.strip()
        prov = provider.strip().lower()
        if not p or not prov:
            raise ExecutionStoreError(400, "invalid_provider_connection", "principal and provider are required")
        now = self.clock()
        clean_scopes = [str(s).strip() for s in scopes if str(s).strip()]
        with self._lock:
            existing = self._fetchone(
                "SELECT * FROM user_provider_connections WHERE principal = ? AND provider = ?",
                (p, prov),
            )
            if existing is None:
                cur = self._exec(
                    """
                    INSERT INTO user_provider_connections
                      (principal, provider, account, status, opt_in_autonomous, scopes_json, connected_at, revoked_at, updated_at, metadata_json)
                    VALUES (?, ?, ?, 'connected', ?, ?, ?, NULL, ?, ?)
                    """,
                    (p, prov, account.strip(), 1 if opt_in_autonomous else 0, json.dumps(clean_scopes), now, now, json.dumps(dict(metadata or {}))),
                )
            else:
                merged = _parse_json_obj(existing["metadata_json"])
                if metadata:
                    merged.update(metadata)
                cur = self._exec(
                    """
                    UPDATE user_provider_connections
                    SET account = ?, status = 'connected', opt_in_autonomous = ?, scopes_json = ?,
                        connected_at = ?, revoked_at = NULL, updated_at = ?, metadata_json = ?
                    WHERE principal = ? AND provider = ?
                    """,
                    (account.strip() or existing["account"], 1 if opt_in_autonomous else 0, json.dumps(clean_scopes), now, now, json.dumps(merged), p, prov),
                )
            cur.close()
            self._commit()
            row = self._fetchone(
                "SELECT * FROM user_provider_connections WHERE principal = ? AND provider = ?",
                (p, prov),
            )
        assert row is not None
        return _provider_connection_row(row)

    def revoke_provider_connection(self, *, principal: str, provider: str) -> dict[str, Any] | None:
        p = principal.strip()
        prov = provider.strip().lower()
        now = self.clock()
        with self._lock:
            existing = self._fetchone(
                "SELECT * FROM user_provider_connections WHERE principal = ? AND provider = ?",
                (p, prov),
            )
            if existing is None:
                return None
            cur = self._exec(
                """
                UPDATE user_provider_connections
                SET status = 'revoked', opt_in_autonomous = 0, revoked_at = ?, updated_at = ?
                WHERE principal = ? AND provider = ?
                """,
                (now, now, p, prov),
            )
            cur.close()
            self._commit()
            row = self._fetchone(
                "SELECT * FROM user_provider_connections WHERE principal = ? AND provider = ?",
                (p, prov),
            )
        return _provider_connection_row(row) if row is not None else None

    def list_provider_connections(self, *, principal: str, include_revoked: bool = False) -> list[dict[str, Any]]:
        with self._lock:
            if include_revoked:
                rows = self._fetchall(
                    "SELECT * FROM user_provider_connections WHERE principal = ? ORDER BY provider ASC",
                    (principal.strip(),),
                )
            else:
                rows = self._fetchall(
                    "SELECT * FROM user_provider_connections WHERE principal = ? AND status = 'connected' ORDER BY provider ASC",
                    (principal.strip(),),
                )
        return [_provider_connection_row(r) for r in rows]
